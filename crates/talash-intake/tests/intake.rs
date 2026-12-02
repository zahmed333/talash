use std::sync::Arc;

use talash_core::{Config, Lake, PlainText};
use talash_intake::*;
use talash_types::util::Rng;
use talash_types::{Event, Filter, Id, MemStore, RunEnd, RunKind, RunStart, Stats, Status, TraceEngine, Value};

fn fx(name: &str) -> Vec<u8> {
    std::fs::read(format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"))).unwrap()
}

fn opts() -> Options {
    Options { default_project: "dflt".into(), now: 777, ..Default::default() }
}

fn hex16(s: &str) -> [u8; 16] {
    let mut o = [0u8; 16];
    for i in 0..16 {
        o[i] = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap();
    }
    o
}

fn hex8(s: &str) -> [u8; 8] {
    let mut o = [0u8; 8];
    for i in 0..8 {
        o[i] = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap();
    }
    o
}

const TRACE: &str = "5b8efff798038103d269b633813fc60c";

fn rid(span: &str) -> Id {
    otel_run_id(hex16(TRACE), hex8(span))
}

fn starts(b: &Batch) -> Vec<&RunStart> {
    b.events.iter().filter_map(|e| if let Event::Start(s) = e { Some(s) } else { None }).collect()
}

fn start_of(b: &Batch, run: Id) -> &RunStart {
    starts(b).into_iter().find(|s| s.run_id == run).unwrap_or_else(|| panic!("no start for {run:x}"))
}

fn end_of(b: &Batch, run: Id) -> &RunEnd {
    b.events.iter().find_map(|e| if let Event::End(x) = e { (x.run_id == run).then_some(x) } else { None }).unwrap_or_else(|| panic!("no end for {run:x}"))
}

fn strs(v: &[Arc<str>]) -> Vec<&str> {
    v.iter().map(|s| &**s).collect()
}

fn attrs(s: &RunStart) -> Vec<(String, Value)> {
    s.attrs.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()
}

fn s(x: &str) -> Value {
    Value::str(x)
}

fn assert_ordered(b: &Batch) {
    let mut seen_start = std::collections::HashSet::new();
    for e in &b.events {
        match e {
            Event::Start(s) => {
                seen_start.insert(s.run_id);
            }
            Event::End(en) => {
                // an End whose Start is in the batch must come after it
                let has_start = b.events.iter().any(|x| matches!(x, Event::Start(s) if s.run_id == en.run_id));
                assert!(!has_start || seen_start.contains(&en.run_id), "End before Start");
            }
            _ => {}
        }
    }
    let pos = |id: Id| b.events.iter().position(|e| matches!(e, Event::Start(s) if s.run_id == id));
    // Duplicate ids or parent cycles (possible in mutated input) have no valid order.
    let all = starts(b);
    let ids: std::collections::HashSet<_> = all.iter().map(|s| s.run_id).collect();
    if ids.len() != all.len() {
        return;
    }
    let parent: std::collections::HashMap<_, _> = all.iter().map(|s| (s.run_id, s.parent_id)).collect();
    for s in &all {
        let (mut cur, mut steps) = (s.run_id, 0);
        while let Some(&p) = parent.get(&cur) {
            cur = p;
            steps += 1;
            if steps > all.len() {
                return;
            }
        }
    }
    for e in &b.events {
        if let Event::Start(s) = e {
            if let (Some(p), Some(c)) = (pos(s.parent_id), pos(s.run_id)) {
                assert!(p <= c, "parent after child");
            }
        }
    }
}

// ---------------------------------------------------------------- OTLP

#[test]
fn otlp_fixture_exact() {
    let b = otlp_json(&fx("otlp_agent.json"), &opts()).unwrap();
    assert!(b.rejected.is_empty(), "{:?}", b.rejected);
    assert_eq!(b.events.len(), 13);
    assert_ordered(&b);
    // Parent first even though the file lists it last.
    assert!(matches!(&b.events[0], Event::Start(s) if s.run_id == rid("00f067aa0ba902b1")));

    let trace = u128::from_str_radix(TRACE, 16).unwrap();
    let conv = id_from_str("conv-42");
    let res = |v: Vec<(String, Value)>| {
        let mut v = v;
        v.push(("resource.service.name".into(), s("travel-svc")));
        v.push(("resource.deployment.environment.name".into(), s("prod")));
        v.push(("resource.service.instance.id".into(), Value::Int(7)));
        v
    };
    let ids = |span: &str| vec![("otel.trace_id".to_string(), s(TRACE)), ("otel.span_id".to_string(), s(span))];

    // root: invoke_agent
    let root = start_of(&b, rid("00f067aa0ba902b1"));
    assert_eq!((root.trace_id, root.parent_id, root.thread_id), (trace, 0, conv));
    assert_eq!((&*root.project, root.ts, root.kind, &*root.name), ("travel-svc", 1_700_000_000_000_000, RunKind::Chain, "invoke_agent travel-bot"));
    let mut want = vec![("provider".to_string(), s("anthropic")), ("env".into(), s("prod")), ("conversation".into(), s("conv-42"))];
    want.extend(ids("00f067aa0ba902b1"));
    want.extend([
        ("gen_ai.operation.name".to_string(), s("invoke_agent")),
        ("gen_ai.agent.name".into(), s("travel-bot")),
        ("otel.span_kind".into(), s("internal")),
        ("otel.scope".into(), s("opentelemetry.instrumentation.genai")),
    ]);
    assert_eq!(attrs(root), res(want));
    assert!(root.tags.is_empty() && root.inputs.is_empty());
    let e = end_of(&b, root.run_id);
    assert_eq!((e.ts, e.status, e.tokens, e.cost_nanos, e.trace_id, e.thread_id, &*e.project), (1_700_000_009_000_000, Status::Success, 0, 0, trace, conv, "travel-svc"));
    assert!(e.outputs.is_empty());

    // chat 1
    let c1 = start_of(&b, rid("00f067aa0ba902b2"));
    assert_eq!((c1.parent_id, c1.ts, c1.kind, &*c1.name), (root.run_id, 1_700_000_001_000_000, RunKind::Llm, "chat claude-sonnet"));
    let mut want = vec![
        ("model".to_string(), s("claude-sonnet")),
        ("provider".into(), s("anthropic")),
        ("env".into(), s("prod")),
        ("conversation".into(), s("conv-42")),
    ];
    want.extend(ids("00f067aa0ba902b2"));
    want.extend([
        ("gen_ai.operation.name".to_string(), s("chat")),
        ("gen_ai.response.model".into(), s("claude-sonnet-20260101")),
        ("gen_ai.usage.input_tokens".into(), Value::Int(120)),
        ("gen_ai.usage.output_tokens".into(), Value::Int(30)),
        ("gen_ai.request.temperature".into(), Value::Float(0.5)),
        ("gen_ai.response.finish_reasons".into(), s("[\"tool_call\"]")),
        ("attr.name".into(), s("clashes-with-reserved-key")),
        ("otel.span_kind".into(), s("client")),
        ("otel.scope".into(), s("opentelemetry.instrumentation.genai")),
    ]);
    assert_eq!(attrs(c1), res(want));
    assert_eq!(strs(&c1.inputs), ["system: You are a helpful travel assistant.", "user: What is the weather in Paris?"]);
    let e1 = end_of(&b, c1.run_id);
    assert_eq!((e1.ts, e1.status, e1.tokens, e1.cost_nanos), (1_700_000_003_000_000, Status::Success, 150, 0));
    assert_eq!(strs(&e1.outputs), ["assistant: [tool_call get_weather({\"city\":\"Paris\"})]"]);

    // tool
    let t = start_of(&b, rid("00f067aa0ba902b3"));
    assert_eq!((t.kind, &*t.name, t.thread_id, t.ts), (RunKind::Tool, "get_weather", 0, 1_700_000_003_000_000));
    let mut want = vec![("env".to_string(), s("prod"))];
    want.extend(ids("00f067aa0ba902b3"));
    want.extend([
        ("gen_ai.operation.name".to_string(), s("execute_tool")),
        ("gen_ai.tool.name".into(), s("get_weather")),
        ("gen_ai.tool.call.id".into(), s("call_1")),
        ("otel.span_kind".into(), s("internal")),
        ("otel.scope".into(), s("opentelemetry.instrumentation.genai")),
    ]);
    assert_eq!(attrs(t), res(want));
    assert_eq!(strs(&t.inputs), ["{\"city\":\"Paris\"}"]);
    let et = end_of(&b, t.run_id);
    assert_eq!((et.ts, et.status, et.tokens, et.thread_id), (1_700_000_004_000_000, Status::Success, 0, 0));
    assert_eq!(strs(&et.outputs), ["{\"temp_c\":18,\"sky\":\"cloudy\"}"]);

    // chat 2: re-sent history
    let c2 = start_of(&b, rid("00f067aa0ba902b4"));
    assert_eq!(
        strs(&c2.inputs),
        [
            "system: You are a helpful travel assistant.",
            "user: What is the weather in Paris?",
            "assistant: [tool_call get_weather({\"city\":\"Paris\"})]",
            "tool: [tool_call_response {\"sky\":\"cloudy\",\"temp_c\":18}]",
        ]
    );
    let e2 = end_of(&b, c2.run_id);
    assert_eq!((e2.tokens, e2.cost_nanos, e2.status, e2.ts), (225, 4_500_000, Status::Success, 1_700_000_006_000_000));
    assert_eq!(strs(&e2.outputs), ["assistant: It is 18 degrees and cloudy in Paris."]);

    // error span
    let er = start_of(&b, rid("00f067aa0ba902b5"));
    assert_eq!(er.kind, RunKind::Llm);
    assert!(er.inputs.is_empty());
    let a = attrs(er);
    assert!(a.contains(&("error.type".into(), s("rate_limit_error"))));
    assert!(a.contains(&("retry".into(), Value::Bool(true))));
    assert!(a.contains(&("otel.status_message".into(), s("429 rate limited"))));
    let ee = end_of(&b, er.run_id);
    assert_eq!((ee.status, ee.tokens, ee.ts), (Status::Error, 0, 1_700_000_007_000_000));

    // legacy events, second resource: talash.project beats service.name; no env
    let t2 = u128::from_str_radix("11111111111111111111111111111111", 16).unwrap();
    let lg = start_of(&b, otel_run_id(hex16("11111111111111111111111111111111"), hex8("2222222222222222")));
    assert_eq!((&*lg.project, lg.trace_id, lg.parent_id, lg.kind, &*lg.name), ("legacy-proj", t2, 0, RunKind::Llm, "completion"));
    assert_eq!(lg.thread_id, id_from_str("sess-9"));
    assert_eq!(strs(&lg.inputs), ["system: Be brief.", "user: Say hello to the legacy exporter"]);
    let a = attrs(lg);
    assert_eq!(a[0], ("model".to_string(), s("gpt-legacy")));
    assert_eq!(a[1], ("provider".to_string(), s("openai")));
    assert!(a.iter().all(|(k, _)| k != "env"));
    let el = end_of(&b, lg.run_id);
    assert_eq!((el.ts, strs(&el.outputs)), (1_700_000_011_500_000, vec!["assistant: hello legacy world"]));

    // no end time: Start only; no gen_ai attrs: Other; kvlist is a JSON string
    let h = start_of(&b, otel_run_id(hex16("11111111111111111111111111111111"), hex8("3333333333333333")));
    assert_eq!((h.kind, &*h.name, h.thread_id), (RunKind::Other, "plain http span", 0));
    assert!(attrs(h).contains(&("tags".to_string(), s("{\"a\":\"b\"}"))));
    assert!(attrs(h).contains(&("http.status_code".to_string(), Value::Int(200))));
    assert!(!b.events.iter().any(|e| matches!(e, Event::End(x) if x.run_id == h.run_id)));
}

#[test]
fn otlp_message_dedup_is_byte_identical() {
    let b = otlp_json(&fx("otlp_agent.json"), &opts()).unwrap();
    let c1 = start_of(&b, rid("00f067aa0ba902b2"));
    let c2 = start_of(&b, rid("00f067aa0ba902b4"));
    let e1 = end_of(&b, c1.run_id);
    // system + user prompt
    assert_eq!(c1.inputs[0].as_bytes(), c2.inputs[0].as_bytes());
    assert_eq!(c1.inputs[1].as_bytes(), c2.inputs[1].as_bytes());
    // the model's tool call, first as output and then as re-sent history
    assert_eq!(e1.outputs[0].as_bytes(), c2.inputs[2].as_bytes());
}

#[test]
fn otlp_project_precedence_and_defaults() {
    let mk = |res: &str| {
        format!(
            r#"{{"resourceSpans":[{{"resource":{{"attributes":[{res}]}},"scopeSpans":[{{"spans":[{{"traceId":"{TRACE}","spanId":"0000000000000001","name":"x","startTimeUnixNano":"5000","endTimeUnixNano":"9000"}}]}}]}}]}}"#
        )
    };
    let proj = |body: String| otlp_json(body.as_bytes(), &opts()).unwrap().events.iter().find_map(|e| if let Event::Start(s) = e { Some(s.project.to_string()) } else { None }).unwrap();
    assert_eq!(proj(mk("")), "dflt");
    assert_eq!(proj(mk(r#"{"key":"service.name","value":{"stringValue":"svc"}}"#)), "svc");
    assert_eq!(
        proj(mk(r#"{"key":"service.name","value":{"stringValue":"svc"}},{"key":"talash.project","value":{"stringValue":"tp"}}"#)),
        "tp"
    );
    let b = otlp_json(mk("").as_bytes(), &opts()).unwrap();
    // 5000 ns = 5 us
    assert_eq!(b.events[0].ts(), 5);
    assert_eq!(b.events[1].ts(), 9);
}

#[test]
fn otlp_kind_mapping_and_tokens() {
    let span = |op: &str, extra: &str| {
        format!(
            r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"traceId":"{TRACE}","spanId":"0000000000000001","name":"n","startTimeUnixNano":"5000","endTimeUnixNano":"9000","attributes":[{{"key":"gen_ai.operation.name","value":{{"stringValue":"{op}"}}}}{extra}]}}]}}]}}]}}"#
        )
    };
    let kind = |op: &str| match &otlp_json(span(op, "").as_bytes(), &opts()).unwrap().events[0] {
        Event::Start(s) => s.kind,
        _ => unreachable!(),
    };
    for (op, k) in [
        ("chat", RunKind::Llm),
        ("text_completion", RunKind::Llm),
        ("generate_content", RunKind::Llm),
        ("execute_tool", RunKind::Tool),
        ("embeddings", RunKind::Embedding),
        ("invoke_agent", RunKind::Chain),
        ("create_agent", RunKind::Chain),
        ("retrieval", RunKind::Retriever),
        ("plan", RunKind::Other),
        ("", RunKind::Other),
    ] {
        assert_eq!(kind(op), k, "{op}");
    }
    let big = r#",{"key":"gen_ai.usage.input_tokens","value":{"intValue":"4000000000"}},{"key":"gen_ai.usage.output_tokens","value":{"intValue":"4000000000"}}"#;
    let b = otlp_json(span("chat", big).as_bytes(), &opts()).unwrap();
    assert_eq!(end_of(&b, rid("0000000000000001")).tokens, u32::MAX);
    // only input tokens
    let b = otlp_json(span("chat", r#",{"key":"gen_ai.usage.input_tokens","value":{"intValue":7}}"#).as_bytes(), &opts()).unwrap();
    assert_eq!(end_of(&b, rid("0000000000000001")).tokens, 7);
    // status given as a string enum
    let body = span("chat", "").replace(r#""name":"n","#, r#""name":"n","status":{"code":"STATUS_CODE_ERROR"},"#);
    let b = otlp_json(body.as_bytes(), &opts()).unwrap();
    assert_eq!(end_of(&b, rid("0000000000000001")).status, Status::Error);
}

#[test]
fn otlp_structured_message_forms() {
    // native arrayValue attributes, system_instructions as parts, a non-text part
    let body = format!(
        r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"traceId":"{TRACE}","spanId":"0000000000000001","name":"n","startTimeUnixNano":"5000","endTimeUnixNano":"9000","attributes":[
        {{"key":"gen_ai.operation.name","value":{{"stringValue":"chat"}}}},
        {{"key":"gen_ai.system_instructions","value":{{"stringValue":"[{{\"type\":\"text\",\"content\":\"a\"}},{{\"type\":\"text\",\"content\":\"b\"}}]"}}}},
        {{"key":"gen_ai.input.messages","value":{{"stringValue":"[{{\"role\":\"user\",\"parts\":[{{\"type\":\"text\",\"content\":\"look\"}},{{\"type\":\"blob\",\"mime_type\":\"image/png\",\"content\":\"AAAA\"}}]}}]"}}}},
        {{"key":"gen_ai.output.messages","value":{{"arrayValue":{{"values":[{{"kvlistValue":{{"values":[{{"key":"role","value":{{"stringValue":"assistant"}}}},{{"key":"content","value":{{"stringValue":"plain content"}}}}]}}}}]}}}}}}
        ]}}]}}]}}]}}"#
    );
    let b = otlp_json(body.as_bytes(), &opts()).unwrap();
    assert!(b.rejected.is_empty(), "{:?}", b.rejected);
    let st = start_of(&b, rid("0000000000000001"));
    assert_eq!(strs(&st.inputs), ["system: a\nb", "user: look\n[blob image/png]"]);
    assert_eq!(strs(&end_of(&b, st.run_id).outputs), ["assistant: plain content"]);
    assert!(attrs(st).iter().all(|(k, _)| !k.contains("messages") && !k.contains("instructions")));
}

// ---------------------------------------------------------------- LangSmith

const U: &str = "aaaaaaaa-0000-4000-8000-00000000000";
fn uid(n: u8) -> Id {
    id_from_str(&format!("{U}{n}"))
}

#[test]
fn langsmith_fixture_exact() {
    let b = langsmith(&fx("langsmith_batch.json"), &opts()).unwrap();
    assert_ordered(&b);
    assert_eq!(
        b.rejected.iter().map(|r| r.index).collect::<Vec<_>>(),
        [4, 8],
        "{:?}",
        b.rejected
    );
    assert!(b.rejected[0].reason.contains("start_time"), "{}", b.rejected[0].reason);
    assert!(b.rejected[1].reason.contains("end_time"));
    assert_eq!(b.events.len(), 8);
    let thread = 0x11111111_2222_4333_8444_555555555555u128;
    let trace = uid(1);
    let ts = |secs: u64, us: u64| 1_714_564_800_000_000 + secs * 1_000_000 + us;

    let r = start_of(&b, uid(1));
    assert_eq!((r.trace_id, r.parent_id, r.thread_id, &*r.project, r.ts, r.kind, &*r.name), (trace, 0, thread, "support", ts(0, 0), RunKind::Chain, "support-agent"));
    assert_eq!(
        attrs(r),
        vec![
            ("conversation".to_string(), s("11111111-2222-4333-8444-555555555555")),
            ("run_type".into(), s("chain")),
            // metadata keys come out in serde_json's (sorted) map order
            ("customer".into(), s("acme")),
            ("attr.name".into(), s("reserved-clash")),
            ("revision".into(), Value::Int(3)),
        ]
    );
    assert_eq!(strs(&r.tags), ["prod", "vip"]);
    assert_eq!(strs(&r.inputs), ["{\"question\":\"Where is my parcel?\"}"]);
    let er = end_of(&b, r.run_id);
    assert_eq!((er.ts, er.status, er.tokens, er.trace_id, er.thread_id, &*er.project), (ts(6, 0), Status::Error, 0, 0, 0, ""));
    assert_eq!(strs(&er.outputs), ["error: AgentTimeout: gave up after 6s"]);

    let l1 = start_of(&b, uid(2));
    assert_eq!((l1.parent_id, l1.ts, l1.kind), (uid(1), ts(1, 500_000), RunKind::Llm));
    assert_eq!(
        attrs(l1),
        vec![
            ("model".to_string(), s("claude-x")),
            ("provider".into(), s("anthropic")),
            ("conversation".into(), s("11111111-2222-4333-8444-555555555555")),
            ("run_type".into(), s("llm")),
        ]
    );
    assert_eq!(strs(&l1.inputs), ["system: You help with parcels.", "user: Where is my parcel?"]);
    let e1 = end_of(&b, l1.run_id);
    assert_eq!((e1.ts, e1.status, e1.tokens, e1.trace_id, e1.thread_id, &*e1.project), (ts(3, 0), Status::Success, 62, trace, thread, "support"));
    assert_eq!(strs(&e1.outputs), ["assistant: Let me look it up.\n[tool_call track({\"id\":\"P-77\"})]"]);

    let t = start_of(&b, uid(3));
    assert_eq!((t.kind, &*t.name, t.ts), (RunKind::Tool, "track", ts(3, 0)));
    assert_eq!(strs(&t.inputs), ["{\"id\":\"P-77\"}"]);
    let et = end_of(&b, t.run_id);
    assert_eq!((et.ts, et.trace_id, et.thread_id, &*et.project, et.tokens), (ts(4, 0), trace, 0, "", 0));
    assert_eq!(strs(&et.outputs), ["{\"output\":\"In transit, arriving Tuesday\"}"]);

    let l2 = start_of(&b, uid(4));
    assert_eq!(l2.ts, ts(4, 0));
    assert_eq!(
        strs(&l2.inputs),
        [
            "system: You help with parcels.",
            "user: Where is my parcel?",
            "assistant: Let me look it up.\n[tool_call track({\"id\":\"P-77\"})]",
            "tool: In transit, arriving Tuesday",
        ]
    );
    let e2 = end_of(&b, l2.run_id);
    assert_eq!((e2.ts, e2.tokens), (ts(5, 250_000), 89));
    assert_eq!(strs(&e2.outputs), ["assistant: Your parcel arrives Tuesday."]);

    // dedup across LangChain-serialised and plain history forms
    assert_eq!(l1.inputs[0].as_bytes(), l2.inputs[0].as_bytes());
    assert_eq!(l1.inputs[1].as_bytes(), l2.inputs[1].as_bytes());
    assert_eq!(e1.outputs[0].as_bytes(), l2.inputs[2].as_bytes());
}

#[test]
fn langsmith_shapes() {
    let o = opts();
    // single create without end: Start only, default project, trace from root rule
    let b = langsmith(br#"{"id":"11111111-1111-4111-8111-111111111111","name":"a","run_type":"prompt","start_time":"2024-02-29T23:59:59.999999Z"}"#, &o).unwrap();
    assert_eq!(b.events.len(), 1);
    let Event::Start(st) = &b.events[0] else { panic!() };
    assert_eq!((&*st.project, st.trace_id, st.kind, st.ts), ("dflt", st.run_id, RunKind::Other, 1_709_251_199_999_999));
    assert!(attrs(st).contains(&("run_type".to_string(), s("prompt"))));
    // single update
    let b = langsmith(br#"{"id":"11111111-1111-4111-8111-111111111111","end_time":"2024-03-01T00:00:00+01:00","outputs":{"usage_metadata":{"total_tokens":5}}}"#, &o).unwrap();
    let Event::End(en) = &b.events[0] else { panic!() };
    assert_eq!((en.ts, en.tokens, en.status), (1_709_247_600_000_000, 5, Status::Success));
    // array of mixed runs; trace id from dotted_order
    let b = langsmith(
        br#"[{"id":"22222222-2222-4222-8222-222222222222","parent_run_id":"11111111-1111-4111-8111-111111111111","dotted_order":"20240101T000000000000Z11111111-1111-4111-8111-111111111111.20240101T000001000000Z22222222-2222-4222-8222-222222222222","start_time":"2024-01-01T00:00:01Z","end_time":"2024-01-01T00:00:02Z","outputs":{"llm_output":{"token_usage":{"prompt_tokens":3,"completion_tokens":4}}}}]"#,
        &o,
    )
    .unwrap();
    let Event::Start(st) = &b.events[0] else { panic!() };
    assert_eq!(st.trace_id, 0x11111111_1111_4111_8111_111111111111);
    let Event::End(en) = &b.events[1] else { panic!() };
    assert_eq!((en.tokens, en.ts), (7, 1_704_067_202_000_000));
    // create with end_time before start is clamped; non-uuid ids are hashed
    let b = langsmith(br#"{"id":"run-1","start_time":"2024-01-01T00:00:05Z","end_time":"2024-01-01T00:00:01Z","error":"boom"}"#, &o).unwrap();
    assert_eq!(b.events.len(), 2);
    assert_eq!(b.events[0].ts(), b.events[1].ts());
    let Event::End(en) = &b.events[1] else { panic!() };
    assert_eq!(en.status, Status::Error);
    // cost
    let b = langsmith(br#"{"id":"run-2","start_time":"2024-01-01T00:00:05Z","end_time":"2024-01-01T00:00:06Z","total_cost":0.0015}"#, &o).unwrap();
    let Event::End(en) = &b.events[1] else { panic!() };
    assert_eq!(en.cost_nanos, 1_500_000);
    // update before its create in the same batch is reordered
    let b = langsmith(
        br#"{"patch":[{"id":"run-3","end_time":"2024-01-01T00:00:06Z"}],"post":[{"id":"run-3","start_time":"2024-01-01T00:00:05Z"}]}"#,
        &o,
    )
    .unwrap();
    assert!(matches!(b.events[0], Event::Start(_)) && matches!(b.events[1], Event::End(_)));
}

// ---------------------------------------------------------------- native & feedback

#[test]
fn native_fixture() {
    let b = native_jsonl(&fx("native.jsonl"), &opts()).unwrap();
    assert_eq!(b.rejected.iter().map(|r| r.index).collect::<Vec<_>>(), [4, 7]);
    assert_eq!(b.events.len(), 5);
    assert_ordered(&b);
    let kinds: Vec<_> = b.events.iter().map(|e| match e {
        Event::Start(s) => format!("S{:x}", s.run_id),
        Event::End(e) => format!("E{:x}", e.run_id),
        Event::Feedback(_) => "F".into(),
    }).collect();
    assert_eq!(kinds, ["Sa", "Sb", "Eb", "S3", "F"]);
    let Event::Start(sb) = &b.events[1] else { panic!() };
    assert_eq!((sb.trace_id, sb.parent_id, sb.thread_id, &*sb.project, sb.ts, sb.kind, &*sb.name), (0xaa, 0xa, 7, "nat", 1_700_000_002_000_000, RunKind::Llm, "native-llm"));
    assert_eq!(attrs(sb), vec![("model".to_string(), s("tiny")), ("n".into(), Value::Int(3)), ("ok".into(), Value::Bool(true)), ("ratio".into(), Value::Float(0.5))]);
    assert_eq!(strs(&sb.tags), ["t1"]);
    assert_eq!(strs(&sb.inputs), ["user: native hello"]);
    let Event::End(eb) = &b.events[2] else { panic!() };
    assert_eq!((eb.tokens, eb.cost_nanos, eb.status, eb.ts), (42, 900, Status::Success, 1_700_000_005_000_000));
    assert_eq!(strs(&eb.outputs), ["assistant: native done"]);
    // empty project falls back to the default
    let Event::Start(s3) = &b.events[3] else { panic!() };
    assert_eq!(&*s3.project, "dflt");
    let Event::Feedback(f) = &b.events[4] else { panic!() };
    assert_eq!((&*f.key, f.score, f.ts, f.trace_id), ("quality", 0.25, 1_700_000_009_000_000, 0xaa));
}

#[test]
fn feedback_fixture() {
    let b = feedback_json(&fx("feedback.json"), &opts()).unwrap();
    assert_eq!(b.rejected.iter().map(|r| r.index).collect::<Vec<_>>(), [2, 3]);
    let fb: Vec<_> = b.events.iter().map(|e| if let Event::Feedback(f) = e { f } else { panic!() }).collect();
    assert_eq!((fb[0].trace_id, &*fb[0].project, &*fb[0].key, fb[0].score, fb[0].ts), (u128::from_str_radix(TRACE, 16).unwrap(), "travel-svc", "helpfulness", 0.9, 1_700_000_100_000_000));
    assert_eq!((fb[1].trace_id, &*fb[1].project, &*fb[1].key, fb[1].score, fb[1].ts), (uid(1), "support", "correct", 1.0, 1_714_565_400_000_000));
    // missing ts uses Options::now
    let b = feedback_json(br#"{"trace_id":"ab","key":"k","score":2}"#, &opts()).unwrap();
    let Event::Feedback(f) = &b.events[0] else { panic!() };
    assert_eq!((f.ts, &*f.project, f.trace_id), (777, "dflt", 0xab));
}

#[test]
fn detect_formats() {
    let d = |body: &str, ct: Option<&str>, path: &str| detect(body.as_bytes(), ct, path);
    assert_eq!(d("", None, "/v1/traces"), Some(Format::Otlp));
    assert_eq!(d("{}", Some("application/json"), "/api/v1/runs/batch"), Some(Format::LangSmith));
    assert_eq!(d("{}", None, "/runs/abc"), Some(Format::LangSmith));
    assert_eq!(d("{}", None, "/feedback"), Some(Format::Feedback));
    assert_eq!(d("{}", Some("application/x-ndjson"), "/ingest/x"), Some(Format::Native));
    assert_eq!(d("{}", None, "/events?x=1"), Some(Format::Native));
    for (file, want) in [
        ("otlp_agent.json", Format::Otlp),
        ("langsmith_batch.json", Format::LangSmith),
        ("native.jsonl", Format::Native),
        ("feedback.json", Format::Feedback),
    ] {
        let body = fx(file);
        assert_eq!(detect(&body, None, "/"), Some(want), "{file}");
    }
    assert_eq!(d("hello", None, "/"), None);
    assert_eq!(d("", None, "/"), None);
}

// ---------------------------------------------------------------- end to end

fn lake_from(events: &[Event], seal: bool) -> Lake<PlainText> {
    let mut lake: Lake<PlainText> = Lake::open(Arc::new(MemStore::new()), Config::default()).unwrap();
    for e in events {
        lake.ingest(e).unwrap();
    }
    if seal {
        lake.flush().unwrap();
        lake.seal_all().unwrap();
        lake.run_jobs().unwrap();
    }
    lake
}

#[test]
fn end_to_end_otlp_queries() {
    let b = otlp_json(&fx("otlp_agent.json"), &opts()).unwrap();
    let trace = u128::from_str_radix(TRACE, 16).unwrap();
    for seal in [false, true] {
        let lake = lake_from(&b.events, seal);
        let mut st = Stats::default();
        let f = || Filter::new("travel-svc");
        let ids = |r: Vec<talash_types::RunRef>| r.into_iter().map(|x| x.run_id).collect::<Vec<_>>();

        let llm = ids(lake.top_runs(&f().eq("kind", "llm"), 10, &mut st));
        assert_eq!(llm, [rid("00f067aa0ba902b5"), rid("00f067aa0ba902b4"), rid("00f067aa0ba902b2")], "seal={seal}");
        assert_eq!(lake.top_runs(&f().eq("model", "claude-sonnet"), 10, &mut st).len(), 3);
        assert_eq!(ids(lake.top_runs(&f().eq("status", "error"), 10, &mut st)), [rid("00f067aa0ba902b5")]);
        assert_eq!(ids(lake.top_runs(&f().eq("kind", "tool"), 10, &mut st)), [rid("00f067aa0ba902b3")]);
        assert_eq!(lake.top_runs(&f().eq("env", "prod"), 10, &mut st).len(), 5);
        assert_eq!(lake.top_runs(&f().eq("provider", "anthropic"), 10, &mut st).len(), 4);
        assert_eq!(ids(lake.top_runs(&Filter::new("legacy-proj").eq("status", "open"), 10, &mut st)).len(), 1);

        let tv = lake.trace("travel-svc", trace, true, &mut st);
        assert_eq!(tv.runs.len(), 5);
        assert_eq!(tv.runs[0].run_id, rid("00f067aa0ba902b1"));
        assert_eq!(tv.runs[0].parent_id, 0);
        assert!(tv.runs[1..].iter().all(|r| r.parent_id == rid("00f067aa0ba902b1")));
        assert!(tv.payload_bytes > 0);

        assert_eq!(lake.search("travel-svc", "paris", &mut st), [id_from_str("conv-42")]);
        assert_eq!(lake.search("legacy-proj", "exporter", &mut st), [id_from_str("sess-9")]);
        assert!(lake.search("travel-svc", "exporter", &mut st).is_empty());

        let agg = lake.aggregate(&f(), &mut st);
        assert_eq!((agg.count, agg.tokens, agg.cost_nanos), (5, 375, 4_500_000));
        let agg = lake.aggregate(&f().eq("kind", "llm"), &mut st);
        assert_eq!((agg.count, agg.tokens), (3, 375));
    }
}

#[test]
fn end_to_end_langsmith_native_feedback() {
    let o = opts();
    let ls = langsmith(&fx("langsmith_batch.json"), &o).unwrap();
    let nat = native_jsonl(&fx("native.jsonl"), &o).unwrap();
    let fb = feedback_json(&fx("feedback.json"), &o).unwrap();
    let mut all = ls.events.clone();
    all.extend(nat.events.clone());
    all.extend(fb.events.clone());
    for seal in [false, true] {
        let lake = lake_from(&all, seal);
        let mut st = Stats::default();
        let f = Filter::new("support");
        // the update-built End (project "") still ends the run
        assert_eq!(lake.top_runs(&f.clone().eq("status", "error"), 10, &mut st).len(), 1);
        assert_eq!(lake.top_runs(&f.clone().eq("status", "open"), 10, &mut st).len(), 0);
        assert_eq!(lake.top_runs(&f.clone().eq("model", "claude-x"), 10, &mut st).len(), 2);
        assert_eq!(lake.top_runs(&f.clone().eq("tag", "vip"), 10, &mut st).len(), 1);
        assert_eq!(lake.top_runs(&f.clone().eq("customer", "acme"), 10, &mut st).len(), 1);
        assert_eq!(lake.aggregate(&f, &mut st).tokens, 62 + 89);
        assert_eq!(lake.trace("support", uid(1), false, &mut st).runs.len(), 4);
        let thread = 0x11111111_2222_4333_8444_555555555555u128;
        assert_eq!(lake.search("support", "parcel", &mut st), [thread]);
        assert_eq!(lake.search("support", "tuesday", &mut st), [thread]);
        // feedback on the root run's trace
        let got = lake.feedback("support", "correct", 1.0, 5, &mut st);
        assert_eq!(got, [(uid(1), Status::Error)]);
        // native
        assert_eq!(lake.aggregate(&Filter::new("nat"), &mut st).tokens, 42);
        assert_eq!(lake.search("nat", "hello", &mut st), [7]);
        assert_eq!(lake.feedback("nat", "quality", 0.5, 5, &mut st), [(0xaa, Status::Open)]);
    }
}

// ---------------------------------------------------------------- robustness

#[test]
fn robustness_cases() {
    let o = opts();
    // whole-body failures
    for body in [&b"{\"resourceSpans\": [ {\"resource\""[..], b"[1,2]", b"\"x\"", b"null", b"{\"foo\":1}", b"\xff\xfe"] {
        assert!(otlp_json(body, &o).is_err(), "{:?}", String::from_utf8_lossy(body));
    }
    assert!(langsmith(b"{\"id\":", &o).is_err());
    assert!(langsmith(b"3", &o).is_err());
    assert!(feedback_json(b"[", &o).is_err());
    // empty batches
    for body in [&b""[..], b"  \n", b"{}"] {
        assert!(otlp_json(body, &o).unwrap().events.is_empty());
    }
    assert!(otlp_json(br#"{"resourceSpans":[]}"#, &o).unwrap().events.is_empty());
    assert!(langsmith(br#"{"post":[],"patch":[]}"#, &o).unwrap().events.is_empty());
    assert!(native_jsonl(b"", &o).unwrap().events.is_empty());
    assert!(feedback_json(b"[]", &o).unwrap().events.is_empty());

    // bad spans next to a good one
    let good = format!(r#"{{"traceId":"{TRACE}","spanId":"00000000000000aa","name":"ok","startTimeUnixNano":"1000"}}"#);
    let bad = [
        r#"{"traceId":"zz","spanId":"00000000000000aa","startTimeUnixNano":"1"}"#.to_string(),
        format!(r#"{{"traceId":"{TRACE}","spanId":"abc","startTimeUnixNano":"1"}}"#),
        format!(r#"{{"traceId":"{TRACE}","spanId":"00000000000000bb","parentSpanId":"nothex!!","startTimeUnixNano":"1"}}"#),
        format!(r#"{{"traceId":"{TRACE}","spanId":"00000000000000cc","startTimeUnixNano":"soon"}}"#),
        format!(r#"{{"traceId":"{TRACE}","spanId":"00000000000000cc","startTimeUnixNano":-5}}"#),
        format!(r#"{{"traceId":"{TRACE}","spanId":"00000000000000cc"}}"#),
        format!(r#"{{"traceId":"{}","spanId":"00000000000000cc","startTimeUnixNano":"1"}}"#, "0".repeat(32)),
        format!(r#"{{"traceId":5,"spanId":"00000000000000cc","startTimeUnixNano":"1"}}"#),
        "17".to_string(),
        "null".to_string(),
    ];
    let spans = std::iter::once(good.clone()).chain(bad.iter().cloned()).collect::<Vec<_>>().join(",");
    let body = format!(r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{spans}]}}]}}]}}"#);
    let b = otlp_json(body.as_bytes(), &o).unwrap();
    assert_eq!(b.events.len(), 1, "{:?}", b.rejected);
    assert_eq!(b.rejected.len(), bad.len());
    assert_eq!(b.rejected.iter().map(|r| r.index).collect::<Vec<_>>(), (1..=bad.len()).collect::<Vec<_>>());

    // wrong types inside otherwise valid spans are tolerated
    let weird = format!(
        r#"{{"resourceSpans":[{{"resource":5,"scopeSpans":[{{"spans":[{{"traceId":"{TRACE}","spanId":"00000000000000aa","name":7,"kind":"x","startTimeUnixNano":"2000","endTimeUnixNano":"1000","attributes":[1,{{"key":3}},{{"key":"gen_ai.usage.input_tokens","value":"nope"}},{{"key":"gen_ai.operation.name","value":{{"intValue":3}}}},{{"key":"a","value":{{}}}}],"events":"x","status":[]}}]}}]}}]}}"#
    );
    let b = otlp_json(weird.as_bytes(), &o).unwrap();
    assert!(b.rejected.is_empty(), "{:?}", b.rejected);
    assert_eq!(b.events.len(), 2);
    assert!(b.events[0].ts() == 2 && b.events[1].ts() == 2, "end clamped to start");

    // absurd timestamps
    let b = otlp_json(
        format!(r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"traceId":"{TRACE}","spanId":"00000000000000aa","startTimeUnixNano":"18446744073709551615","endTimeUnixNano":"18446744073709551615"}},{{"traceId":"{TRACE}","spanId":"00000000000000ab","startTimeUnixNano":"18446744073709551616"}}]}}]}}]}}"#).as_bytes(),
        &o,
    )
    .unwrap();
    assert_eq!((b.events.len(), b.rejected.len()), (2, 1));
    assert_eq!(b.events[0].ts(), u64::MAX / 1000);
    let b = langsmith(br#"[{"id":"a","start_time":"9999-12-31T23:59:59.999999Z"},{"id":"b","start_time":"10000-01-01T00:00:00Z"},{"id":"c","start_time":"0001-01-01T00:00:00Z"},{"id":"d","start_time":"2024-01-01T00:00:00+99:00"}]"#, &o).unwrap();
    assert_eq!((b.events.len(), b.rejected.len()), (1, 3));
    assert_eq!(b.events[0].ts(), 253_402_300_799_999_999);

    // duplicates pass through (the engine ignores the repeat); order is stable
    let dup = format!(r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{good},{good}]}}]}}]}}"#);
    let b = otlp_json(dup.as_bytes(), &o).unwrap();
    assert_eq!(b.events.len(), 2);
    let lake = lake_from(&b.events, false);
    let mut st = Stats::default();
    assert_eq!(lake.aggregate(&Filter::new("dflt"), &mut st).count, 1);

    // wrong types in LangSmith / feedback / native
    let b = langsmith(br#"[{"id":5},{"id":"x","start_time":7},{"id":"y","start_time":"2024-01-01T00:00:00Z","inputs":7,"outputs":[1],"tags":"no","extra":3,"name":9},"s",null,{"id":"z","end_time":"2024-01-01T00:00:00Z","error":{"a":1}}]"#, &o).unwrap();
    assert_eq!(b.rejected.iter().map(|r| r.index).collect::<Vec<_>>(), [0, 1, 3, 4]);
    assert_eq!(b.events.len(), 2);
    let b = feedback_json(br#"[{"trace_id":5,"key":"k","score":1},{"trace_id":"a","key":"k","score":"x"},{"trace_id":"a","key":"k","score":null},{"trace_id":"a","key":"k","score":1,"ts":-3}]"#, &o).unwrap();
    assert!(b.events.is_empty() && b.rejected.len() == 4, "{:?}", b);
    assert!(feedback_json(br#"{"trace_id":"a","key":"k","score":1e999}"#, &o).is_err());
    let b = native_jsonl(b"{\"type\":\"start\"\n\xff\xfe\n[]\n{\"type\":\"end\",\"project\":\"p\",\"ts\":1,\"status\":\"open\"}", &o).unwrap();
    assert_eq!((b.events.len(), b.rejected.len()), (0, 4));
}

#[test]
fn big_message_and_truncation() {
    let big = "x".repeat(2 << 20);
    let body = format!(
        r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"traceId":"{TRACE}","spanId":"00000000000000aa","startTimeUnixNano":"1000","endTimeUnixNano":"2000","attributes":[{{"key":"gen_ai.operation.name","value":{{"stringValue":"chat"}}}},{{"key":"gen_ai.input.messages","value":{{"stringValue":"[{{\"role\":\"user\",\"content\":\"{big}\"}}]"}}}},{{"key":"blob","value":{{"stringValue":"{big}"}}}}]}}]}}]}}]}}"#
    );
    let b = otlp_json(body.as_bytes(), &opts()).unwrap();
    let st = start_of(&b, rid("00000000000000aa"));
    assert_eq!(st.inputs[0].len(), "user: ".len() + (2 << 20));
    // with a cap the cut is deterministic and lands on a char boundary
    let small = Options { max_text_bytes: 1000, ..opts() };
    let body2 = body.replace(&big, &"é".repeat(2 << 20));
    let b = otlp_json(body2.as_bytes(), &small).unwrap();
    let st = start_of(&b, rid("00000000000000aa"));
    assert!(st.inputs[0].ends_with("[truncated]") && st.inputs[0].len() < 1100);
    let Value::Str(blob) = &st.attrs.iter().find(|(k, _)| &**k == "blob").unwrap().1 else { panic!() };
    assert!(blob.ends_with("[truncated]") && blob.len() < 1100);
    let b2 = otlp_json(body2.as_bytes(), &small).unwrap();
    assert_eq!(start_of(&b2, rid("00000000000000aa")).inputs, st.inputs);
}

#[test]
fn deep_nesting_does_not_overflow() {
    let o = opts();
    for depth in [10usize, 100, 127, 129, 5000, 200_000] {
        let nested = format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
        let av = format!(r#"{{"arrayValue":{{"values":[{}]}}}}"#, "{\"arrayValue\":{\"values\":[".repeat(depth / 4) + "{\"intValue\":1}" + &"]}}".repeat(depth / 4));
        let body = format!(
            r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"traceId":"{TRACE}","spanId":"00000000000000aa","startTimeUnixNano":"1000","endTimeUnixNano":"2000","attributes":[{{"key":"deep","value":{av}}},{{"key":"gen_ai.input.messages","value":{{"stringValue":{}}}}}]}}]}}]}}]}}"#,
            serde_json::to_string(&nested).unwrap()
        );
        let _ = otlp_json(body.as_bytes(), &o);
        let ls = format!(r#"{{"id":"a","start_time":"2024-01-01T00:00:00Z","inputs":{{"messages":{nested}}},"extra":{{"metadata":{{"k":{nested}}}}}}}"#);
        let _ = langsmith(ls.as_bytes(), &o);
        let _ = native_jsonl(nested.as_bytes(), &o);
        let _ = feedback_json(nested.as_bytes(), &o);
    }
    // within serde_json's limit the value is kept as a JSON string
    let nested = format!("{}1{}", "[".repeat(60), "]".repeat(60));
    let ls = format!(r#"{{"id":"a","start_time":"2024-01-01T00:00:00Z","extra":{{"metadata":{{"k":{nested}}}}}}}"#);
    let b = langsmith(ls.as_bytes(), &o).unwrap();
    assert_eq!(b.events.len(), 1);
}

#[test]
fn attribute_cap() {
    let many: Vec<String> = (0..5000).map(|i| format!(r#"{{"key":"k{i}","value":{{"intValue":{i}}}}}"#)).collect();
    let body = format!(
        r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"traceId":"{TRACE}","spanId":"00000000000000aa","startTimeUnixNano":"1000","attributes":[{}]}}]}}]}}]}}"#,
        many.join(",")
    );
    let b = otlp_json(body.as_bytes(), &opts()).unwrap();
    assert_eq!(start_of(&b, rid("00000000000000aa")).attrs.len(), 256);
}

// ---------------------------------------------------------------- fuzz

fn mutate(src: &[u8], rng: &mut Rng) -> Vec<u8> {
    let mut b = src.to_vec();
    for _ in 0..1 + rng.below(8) {
        if b.is_empty() {
            break;
        }
        let i = rng.below(b.len() as u64) as usize;
        match rng.below(7) {
            0 => b[i] = rng.below(256) as u8,
            1 => {
                b.truncate(i);
            }
            2 => {
                b.remove(i);
            }
            3 => b.insert(i, b"{}[]\":,0123456789-\\ntruefalsenull"[rng.below(30) as usize]),
            4 => {
                let j = (i + rng.below(64) as usize).min(b.len());
                let chunk = b[i..j].to_vec();
                let at = rng.below(b.len() as u64) as usize;
                b.splice(at..at, chunk);
            }
            5 => {
                // flip a digit
                if let Some(p) = b[i..].iter().position(u8::is_ascii_digit) {
                    b[i + p] = b'0' + rng.below(10) as u8;
                }
            }
            _ => {
                let j = (i + rng.below(32) as usize).min(b.len());
                b.drain(i..j);
            }
        }
    }
    b
}

#[test]
fn fuzz_mutated_fixtures_never_panic() {
    let o = opts();
    let seeds: Vec<(&str, Vec<u8>)> = ["otlp_agent.json", "langsmith_batch.json", "native.jsonl", "feedback.json"].iter().map(|n| (*n, fx(n))).collect();
    let mut rng = Rng::new(0xfeed_beef);
    let mut ok = 0;
    for it in 0..4000 {
        for (name, src) in &seeds {
            let m = mutate(src, &mut rng);
            let adapters: [&dyn Fn(&[u8], &Options) -> Result<Batch, IntakeError>; 4] = [&otlp_json, &langsmith, &native_jsonl, &feedback_json];
            // every adapter gets every mutation, not just its own format
            for a in adapters {
                if let Ok(b) = a(&m, &o) {
                    ok += 1;
                    // the output must still honour the ordering contract
                    if it % 50 == 0 {
                        assert_ordered(&b);
                    }
                }
            }
            let _ = detect(&m, None, "/");
            let _ = name;
        }
    }
    assert!(ok > 1000, "mutations should often still parse ({ok})");
}

// ---------------------------------------------------------------- throughput

#[test]
#[ignore]
fn throughput() {
    let o = opts();
    let rep = |first: &str, mid: &str, last: &str, n: usize| -> Vec<u8> { format!("{first}{}{last}", vec![mid; n].join(",")).into_bytes() };
    let otlp = String::from_utf8(fx("otlp_agent.json")).unwrap();
    // pull the span array of the first resource out and repeat it with fresh trace ids
    let v: serde_json::Value = serde_json::from_str(&otlp).unwrap();
    let mut spans = Vec::new();
    for i in 0..2000u32 {
        for sp in v["resourceSpans"][0]["scopeSpans"][0]["spans"].as_array().unwrap() {
            let mut sp = sp.clone();
            sp["traceId"] = format!("{i:032x}").into();
            spans.push(sp);
        }
    }
    let otlp_body = serde_json::to_vec(&serde_json::json!({"resourceSpans":[{"resource":v["resourceSpans"][0]["resource"],"scopeSpans":[{"spans":spans}]}]})).unwrap();

    let ls: serde_json::Value = serde_json::from_slice(&fx("langsmith_batch.json")).unwrap();
    let (mut post, mut patch) = (Vec::new(), Vec::new());
    for i in 0..2000u32 {
        let fix = |x: &serde_json::Value| {
            let mut s = serde_json::to_string(x).unwrap();
            for n in 1..=4 {
                s = s.replace(&format!("{U}{n}"), &format!("{i:08x}-0000-4000-8000-00000000000{n}"));
            }
            s
        };
        post.extend(ls["post"].as_array().unwrap().iter().take(4).map(&fix));
        patch.extend(ls["patch"].as_array().unwrap().iter().take(3).map(&fix));
    }
    let ls_body = rep(r#"{"post":["#, &post.join(","), "]", 1).into_iter().chain(format!(r#","patch":[{}]}}"#, patch.join(",")).into_bytes()).collect::<Vec<u8>>();

    let native = fx("native.jsonl");
    let native_body: Vec<u8> = (0..20_000).flat_map(|_| native.clone()).collect();
    let fb = {
        let one = r#"{"trace_id":"ab","project":"p","key":"k","score":0.5,"ts":5}"#;
        rep("[", one, "]", 100_000)
    };

    type F = fn(&[u8], &Options) -> Result<Batch, IntakeError>;
    for (name, body, f) in [("otlp", &otlp_body, otlp_json as F), ("langsmith", &ls_body, langsmith as F), ("native", &native_body, native_jsonl as F), ("feedback", &fb, feedback_json as F)] {
        let mut events = 0;
        let t = std::time::Instant::now();
        let mut iters = 0;
        while t.elapsed().as_secs_f64() < 1.0 {
            let b = f(body, &o).unwrap();
            events = b.events.len();
            std::hint::black_box(&b);
            iters += 1;
        }
        let secs = t.elapsed().as_secs_f64();
        println!(
            "{name:10} {:6.1} MB/s  {:9.0} events/s  ({} bytes, {} events/body, {} iters)",
            body.len() as f64 * iters as f64 / secs / 1e6,
            events as f64 * iters as f64 / secs,
            body.len(),
            events,
            iters
        );
    }
}
