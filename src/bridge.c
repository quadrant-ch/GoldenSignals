#include "bridge.h"
#include <curl/curl.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

double gs_cpu(void) { return (double)clock() / CLOCKS_PER_SEC; }

int gs_init(void) { return curl_global_init(CURL_GLOBAL_DEFAULT) == CURLE_OK; }

void gs_take(const Buffer *b, unsigned char *out, size_t n) {
    if (n && n == b->len)
        memcpy(out, b->data, n);
    free(b->data);
}

static size_t append(char *data, size_t size, size_t count, void *ctx) {
    Buffer *b = ctx;
    size_t n = size * count;
    if (!n || n > (256u << 20) - b->len)
        return 0;
    void *p = realloc(b->data, b->len + n);
    if (!p)
        return 0;
    b->data = p;
    memcpy((char *)p + b->len, data, n);
    b->len += n;
    return n;
}

// A GET with no object returns a distinct sentinel for an empty S3 prefix.
static Buffer request(const char *url, size_t len, int op, const char *body, size_t n,
                      const char *token, size_t token_len, long timeout_ms, const char *range) {
    Buffer result = {0};
    // Reuse S3 connections across tasks. Each caller owns its handle for
    // the entire transfer. Keep one idle reader and one idle writer.
    static _Atomic(CURL *) idle[2];
    _Atomic(CURL *) *slot = &idle[op != 0];
    CURL *c = op == 2 ? NULL : atomic_exchange(slot, NULL);
    if (!c)
        c = curl_easy_init();
    if (!c)
        return (Buffer){NULL, SIZE_MAX};
    char *address = strndup(url, len);
    struct curl_slist *headers =
        curl_slist_append(NULL, op == 2 ? "Content-Type: application/json"
                                        : "Content-Type: application/octet-stream");
    long status = 0;
    if (!address || !headers)
        goto done;
    const char *ca = getenv("SSL_CERT_FILE");
    if (ca && *ca)
        curl_easy_setopt(c, CURLOPT_CAINFO, ca);
    curl_easy_setopt(c, CURLOPT_URL, address);
    curl_easy_setopt(c, CURLOPT_PROTOCOLS_STR, "http,https");
    curl_easy_setopt(c, CURLOPT_TIMEOUT_MS, timeout_ms);
    if (range && curl_easy_setopt(c, CURLOPT_RANGE, range) != CURLE_OK)
        goto done;
    curl_easy_setopt(c, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(c, CURLOPT_WRITEFUNCTION, append);
    curl_easy_setopt(c, CURLOPT_WRITEDATA, &result);
    if (token_len) {
        char *credential = strndup(token, token_len);
        if (!credential)
            goto done;
        CURLcode rc = curl_easy_setopt(c, CURLOPT_XOAUTH2_BEARER, credential);
        free(credential);
        if (rc != CURLE_OK || curl_easy_setopt(c, CURLOPT_HTTPAUTH, CURLAUTH_BEARER) != CURLE_OK)
            goto done;
    }
    if (op == 3) {
        curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, "DELETE");
    } else if (op) {
        curl_easy_setopt(c, CURLOPT_CUSTOMREQUEST, op == 2 ? "POST" : "PUT");
        curl_easy_setopt(c, CURLOPT_POSTFIELDS, body);
        curl_easy_setopt(c, CURLOPT_POSTFIELDSIZE, (long)n);
        curl_easy_setopt(c, CURLOPT_HTTPHEADER, headers);
    }
    if (op != 2) {
        char sig[128];
        const char *region = getenv("AWS_REGION");
        snprintf(sig, sizeof sig, "aws:amz:%s:s3", region ? region : "us-east-1");
        curl_easy_setopt(c, CURLOPT_AWS_SIGV4, sig);
        curl_easy_setopt(c, CURLOPT_USERNAME, getenv("AWS_ACCESS_KEY_ID"));
        curl_easy_setopt(c, CURLOPT_PASSWORD, getenv("AWS_SECRET_ACCESS_KEY"));
    }
    if (curl_easy_perform(c) == CURLE_OK)
        curl_easy_getinfo(c, CURLINFO_RESPONSE_CODE, &status);
done:
    if (op != 2) {
        curl_easy_reset(c);
        c = atomic_exchange(slot, c);
    }
    if (c)
        curl_easy_cleanup(c);
    curl_slist_free_all(headers);
    free(address);
    if (range ? (status == 206 || status == 200) : (status >= 200 && status < 300))
        return result;
    free(result.data);
    return (Buffer){NULL, status == 404 ? SIZE_MAX - 1 : SIZE_MAX};
}

Buffer gs_request(const char *url, size_t len, int op, const char *body, size_t n, uint64_t timeout_ms) {
    return request(url, len, op, body, n, NULL, 0, (long)timeout_ms, NULL);
}

Buffer gs_range(const char *url, size_t len, uint64_t first, uint64_t last, uint64_t timeout_ms) {
    char range[48];
    snprintf(range, sizeof range, "%llu-%llu", (unsigned long long)first, (unsigned long long)last);
    return request(url, len, 0, NULL, 0, NULL, 0, (long)timeout_ms, range);
}

Buffer gs_query(const char *url, size_t len, const char *body, size_t n,
                const char *token, size_t token_len) {
    return request(url, len, 2, body, n, token, token_len, 10000L, NULL);
}

#ifndef WITH_PARQUET
int gs_has_parquet(void) { return 0; }
Buffer gs_parquet_write(const Point *p, size_t n, const char *meta, size_t len) {
    return (Buffer){0};
}
Buffer gs_parquet_read(const char *p, size_t n, Point *rows, size_t count) { return (Buffer){0}; }
#endif
