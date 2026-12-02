/* talash C ABI. Everything is JSON in, JSON out; the request and response
 * shapes are documented in the talash-wire crate.
 *
 * Thread safety: one tl_lake handle must not be used from two threads at the
 * same time (successive calls from different threads are fine). Distinct
 * handles are independent. tl_free may be called from any thread.
 *
 * Every function catches internal panics and reports them as an error
 * response; after such an error, close the handle.
 */
#ifndef TALASH_H
#define TALASH_H

#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct tl_lake tl_lake;

/* Open a lake. data_dir NULL means in memory, otherwise it persists under that
 * directory (UTF-8 path). Returns NULL on failure; if err_out is not NULL it
 * receives an error message (free with tl_free) or NULL on success. */
tl_lake *tl_open(const char *data_dir, char **err_out);

/* Run one JSON request of len bytes (no NUL needed). Returns a NUL-terminated
 * JSON response, {"ok":true,"result":...,"stats":{...}} or
 * {"ok":false,"error":"..."}, that must be released with tl_free. Invalid
 * input (including NULL arguments) yields an error response, never a crash.
 * NULL is returned only when out of memory. */
char *tl_request(tl_lake *lake, const char *request_json, size_t len);

/* Release a string returned by tl_open (err_out) or tl_request. NULL is ignored. */
void tl_free(char *s);

/* Flush and close the lake. NULL is ignored; the handle is invalid afterwards. */
void tl_close(tl_lake *lake);

#ifdef __cplusplus
}
#endif

#endif /* TALASH_H */
