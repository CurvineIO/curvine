#ifndef CURVINE_RDMA_LIBFABRIC_SHIM_H
#define CURVINE_RDMA_LIBFABRIC_SHIM_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct cvfi_domain cvfi_domain;
typedef struct cvfi_ep cvfi_ep;

enum cvfi_error_kind {
    CVFI_ERR_OK = 0,
    CVFI_ERR_UNSUPPORTED = 1,
    CVFI_ERR_INVALID_CONFIG = 2,
    CVFI_ERR_MEMORY = 3,
    CVFI_ERR_PERMISSION_DENIED = 4,
    CVFI_ERR_NOT_CONNECTED = 5,
    CVFI_ERR_QUEUE_FULL = 6,
    CVFI_ERR_TIMEOUT = 7,
    CVFI_ERR_IO = 8,
};

int cvfi_domain_open(const char *node, cvfi_domain **out, char *errbuf,
                     size_t errlen);
int cvfi_domain_close(cvfi_domain *dom);
unsigned int cvfi_domain_mr_mode(const cvfi_domain *dom);
int cvfi_domain_uses_virt_addr(const cvfi_domain *dom);
size_t cvfi_domain_max_inject(const cvfi_domain *dom);
int cvfi_domain_uses_prov_key(const cvfi_domain *dom);
size_t cvfi_domain_mr_key_size(const cvfi_domain *dom);

int cvfi_mr_register(cvfi_domain *dom, void *buf, size_t len, int local_write,
                     int remote_write, int remote_read, uint64_t requested_key,
                     void **mr_out);
int cvfi_mr_close(void *mr);
uint64_t cvfi_mr_key(void *mr);
void *cvfi_mr_desc(void *mr);

int cvfi_ep_create(cvfi_domain *dom, size_t tx_depth, size_t rx_depth,
                   cvfi_ep **out, uint8_t *addr, size_t addr_cap,
                   size_t *addr_len);
int cvfi_ep_local_addr(cvfi_ep *ep, uint8_t *addr, size_t *len);
int cvfi_ep_getpeer(cvfi_ep *ep, uint8_t *addr, size_t *len);
int cvfi_ep_connect(cvfi_ep *ep, const uint8_t *remote, size_t remote_len);
int cvfi_ep_relisten(cvfi_ep *ep, int keep_port);

enum cvfi_eq_event_type {
    CVFI_EVENT_NONE = 0,
    CVFI_EVENT_CONNREQ_ACCEPTED = 1,
    CVFI_EVENT_CONNECTED = 2,
    CVFI_EVENT_SHUTDOWN = 3,
    CVFI_EVENT_ERROR = 4,
};

typedef struct cvfi_eq_event {
    int type;
    int err;
} cvfi_eq_event;

int cvfi_ep_poll_eq(cvfi_ep *ep, cvfi_eq_event *out);

typedef struct cvfi_cq_entry {
    void *ctx;
    size_t len;
    int is_error;
    int err;
} cvfi_cq_entry;

int cvfi_ep_poll_cq(cvfi_ep *ep, cvfi_cq_entry *out, size_t max_entries);

int cvfi_ep_post_send(cvfi_ep *ep, const void *buf, size_t len, void *desc,
                      void *ctx);
int cvfi_ep_post_recv(cvfi_ep *ep, void *buf, size_t len, void *desc,
                      void *ctx);
int cvfi_ep_post_write(cvfi_ep *ep, const void *buf, size_t len, void *desc,
                       uint64_t remote_addr, uint64_t remote_key, void *ctx);
int cvfi_ep_post_read(cvfi_ep *ep, void *buf, size_t len, void *desc,
                      uint64_t remote_addr, uint64_t remote_key, void *ctx);
int cvfi_ep_post_inject_write(cvfi_ep *ep, const uint8_t *buf, size_t len,
                              uint64_t remote_addr, uint64_t remote_key,
                              void *ctx);
int cvfi_ep_close(cvfi_ep *ep);

int cvfi_error_kind(int fi_err);
void cvfi_error_message(int fi_err, char *buf, size_t len);

#ifdef __cplusplus
}
#endif

#endif
