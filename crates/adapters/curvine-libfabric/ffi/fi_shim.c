#define _GNU_SOURCE

#include "fi_shim.h"

#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include <rdma/fabric.h>
#include <rdma/fi_cm.h>
#include <rdma/fi_domain.h>
#include <rdma/fi_endpoint.h>
#include <rdma/fi_eq.h>
#include <rdma/fi_errno.h>
#include <rdma/fi_rma.h>

enum cvfi_ep_state {
    CVFI_EP_LISTENING = 0,
    CVFI_EP_CONNECTING = 1,
    CVFI_EP_ACCEPTING = 2,
    CVFI_EP_CONNECTED = 3,
    CVFI_EP_DISCONNECTED = 4,
    CVFI_EP_CLOSED = 5,
};

union cvfi_addr_buf {
    struct sockaddr_storage storage;
    uint8_t bytes[256];
};

struct cvfi_domain {
    struct fid_fabric *fabric;
    struct fid_domain *domain;
    struct fi_info *srv_info;
    struct fi_info *cli_info;
    char *node;
    int mr_mode;
    size_t mr_key_size;
    size_t max_inject;
    uint64_t tx_completion_flags;
};

struct cvfi_ep {
    cvfi_domain *dom;
    struct fid_eq *eq;
    struct fid_cq *cq;
    struct fid_pep *pep;
    struct fid_ep *ep;
    size_t tx_depth;
    size_t rx_depth;
    int state;
    int pending_cq_err;
    union cvfi_addr_buf local_addr;
    size_t local_addr_len;
    struct fi_info *pending_req;
    struct fi_info *pending_reject;
};

static void cvfi_set_err(char *errbuf, size_t errlen, const char *msg) {
    if (!errbuf || errlen == 0) {
        return;
    }
    if (!msg) {
        msg = "";
    }
    snprintf(errbuf, errlen, "%s", msg);
}

static struct fi_info *cvfi_make_hints(const char *node,
                                       uint64_t completion_flags) {
    struct fi_info *hints = fi_allocinfo();
    if (!hints) {
        return NULL;
    }
    hints->ep_attr->type = FI_EP_MSG;
    hints->caps = FI_MSG | FI_RMA;
    hints->mode = FI_RX_CQ_DATA;
    hints->domain_attr->threading = FI_THREAD_SAFE;
    hints->domain_attr->mr_mode = FI_MR_LOCAL | FI_MR_VIRT_ADDR |
                                  FI_MR_ALLOCATED | FI_MR_PROV_KEY;
    hints->tx_attr->op_flags = completion_flags;
    hints->addr_format = (node && strchr(node, ':')) ? FI_SOCKADDR_IN6
                                                     : FI_SOCKADDR_IN;
    return hints;
}

static int cvfi_addr_family(const uint8_t *addr, size_t len,
                            sa_family_t *family) {
    if (!addr || len < sizeof(sa_family_t) || !family) {
        return -FI_EINVAL;
    }
    memcpy(family, addr, sizeof(*family));
    return 0;
}

static int cvfi_addr_port(const uint8_t *addr, size_t len) {
    sa_family_t fam;
    if (cvfi_addr_family(addr, len, &fam)) {
        return 0;
    }
    if (fam == AF_INET && len >= sizeof(struct sockaddr_in)) {
        struct sockaddr_in sin;
        memcpy(&sin, addr, sizeof(sin));
        return ntohs(sin.sin_port);
    }
    if (fam == AF_INET6 && len >= sizeof(struct sockaddr_in6)) {
        struct sockaddr_in6 sin6;
        memcpy(&sin6, addr, sizeof(sin6));
        return ntohs(sin6.sin6_port);
    }
    return 0;
}

static int cvfi_patch_port(void *addr, size_t len, int port) {
    if (!addr || len < sizeof(sa_family_t)) {
        return -FI_EINVAL;
    }
    sa_family_t fam;
    memcpy(&fam, addr, sizeof(fam));
    uint16_t port_be = htons((uint16_t)port);
    if (fam == AF_INET && len >= sizeof(struct sockaddr_in)) {
        memcpy((uint8_t *)addr + offsetof(struct sockaddr_in, sin_port),
               &port_be, sizeof(port_be));
        return 0;
    }
    if (fam == AF_INET6 && len >= sizeof(struct sockaddr_in6)) {
        memcpy((uint8_t *)addr + offsetof(struct sockaddr_in6, sin6_port),
               &port_be, sizeof(port_be));
        return 0;
    }
    return -FI_EINVAL;
}

static int cvfi_addr_valid(const uint8_t *addr, size_t len) {
    sa_family_t fam;
    if (cvfi_addr_family(addr, len, &fam)) {
        return 0;
    }
    if (fam == AF_INET) {
        return len == sizeof(struct sockaddr_in);
    }
    if (fam == AF_INET6) {
        return len == sizeof(struct sockaddr_in6);
    }
    return 0;
}

static int cvfi_addr_format_supported(uint32_t format) {
    return format == FI_SOCKADDR_IN || format == FI_SOCKADDR_IN6 ||
           format == FI_SOCKADDR;
}

static int cvfi_info_has_caps(const struct fi_info *info, uint64_t caps) {
    if (!info) {
        return 0;
    }
    uint64_t all = info->caps;
    if (info->domain_attr) {
        all |= info->domain_attr->caps;
    }
    return (all & caps) == caps;
}

static int cvfi_normalize_mr_mode(int mode, int *out) {
    if (!out || mode < 0) {
        return -FI_EINVAL;
    }
    /* Legacy fi_mr_mode enum values (FI_MR_BASIC/FI_MR_SCALABLE). */
    if (mode == 1) {
        *out = FI_MR_VIRT_ADDR | FI_MR_ALLOCATED | FI_MR_PROV_KEY;
        return 0;
    }
    if (mode == 2) {
        *out = 0;
        return 0;
    }
    if (mode & 3) {
        return -FI_EINVAL;
    }
    const int supported = FI_MR_LOCAL | FI_MR_VIRT_ADDR | FI_MR_ALLOCATED |
                          FI_MR_PROV_KEY | FI_MR_RMA_EVENT;
    if (mode & ~supported) {
        return -FI_EOPNOTSUPP;
    }
    *out = mode;
    return 0;
}

static int cvfi_str_eq(const char *a, const char *b) {
    if (!a && !b) {
        return 1;
    }
    if (!a || !b) {
        return 0;
    }
    return strcmp(a, b) == 0;
}

static int cvfi_same_provider(const struct fi_info *a,
                              const struct fi_info *b) {
    if (!a || !b || !a->fabric_attr || !b->fabric_attr ||
        !a->domain_attr || !b->domain_attr) {
        return 0;
    }
    return cvfi_str_eq(a->fabric_attr->prov_name, b->fabric_attr->prov_name) &&
           cvfi_str_eq(a->fabric_attr->name, b->fabric_attr->name) &&
           cvfi_str_eq(a->domain_attr->name, b->domain_attr->name);
}

static int cvfi_hint_set_str(char **dst, const char *src) {
    if (!src) {
        return 0;
    }
    char *copy = strdup(src);
    if (!copy) {
        return -FI_ENOMEM;
    }
    free(*dst);
    *dst = copy;
    return 0;
}

static int cvfi_pin_hints(struct fi_info *hints, const struct fi_info *srv) {
    if (!hints || !hints->fabric_attr || !hints->domain_attr || !srv ||
        !srv->fabric_attr || !srv->domain_attr) {
        return -FI_EINVAL;
    }
    int ret = cvfi_hint_set_str(&hints->fabric_attr->prov_name,
                                srv->fabric_attr->prov_name);
    if (!ret) {
        ret = cvfi_hint_set_str(&hints->fabric_attr->name,
                                srv->fabric_attr->name);
    }
    if (!ret) {
        ret = cvfi_hint_set_str(&hints->domain_attr->name,
                                srv->domain_attr->name);
    }
    return ret;
}

static int cvfi_validate_remote_visibility(const struct fi_info *info,
                                           uint64_t completion_flags) {
    if (!info || !info->tx_attr) {
        return -FI_EINVAL;
    }
    if (completion_flags == FI_DELIVERY_COMPLETE) {
        return FI_SUCCESS;
    }
    // Without delivery-complete initiator semantics, target visibility must
    // be reconstructible from ordered RMA writes plus a subsequent send.
    uint64_t required_order = FI_ORDER_RMA_WAW | FI_ORDER_SAW;
    if ((info->tx_attr->msg_order & required_order) != required_order) {
        return -FI_EOPNOTSUPP;
    }
    return FI_SUCCESS;
}

static int cvfi_validate_info(const struct fi_info *info, uint64_t completion_flags,
                              int *mr_mode_out) {
    if (!info || !info->domain_attr || !info->fabric_attr ||
        !info->tx_attr || !info->rx_attr) {
        return -FI_EINVAL;
    }
    if (!cvfi_addr_format_supported(info->addr_format)) {
        return -FI_EOPNOTSUPP;
    }
    if (!cvfi_info_has_caps(info, FI_MSG | FI_RMA | FI_REMOTE_WRITE)) {
        return -FI_EOPNOTSUPP;
    }
    if ((info->tx_attr->op_flags & completion_flags) != completion_flags) {
        return -FI_EOPNOTSUPP;
    }
    int visibility_ret = cvfi_validate_remote_visibility(info, completion_flags);
    if (visibility_ret) {
        return visibility_ret;
    }
    if (info->domain_attr->threading != FI_THREAD_SAFE) {
        return -FI_EOPNOTSUPP;
    }
    int mode = 0;
    int ret = cvfi_normalize_mr_mode(info->domain_attr->mr_mode, &mode);
    if (ret) {
        return ret;
    }
    if (mode & (FI_MR_RAW | FI_MR_ENDPOINT | FI_MR_MMU_NOTIFY)) {
        return -FI_EOPNOTSUPP;
    }
    if (mr_mode_out) {
        *mr_mode_out = mode;
    }
    return FI_SUCCESS;
}

int cvfi_domain_open(const char *node, cvfi_domain **out, char *errbuf,
                     size_t errlen) {
    if (!node || !out) {
        cvfi_set_err(errbuf, errlen, "invalid argument");
        return -FI_EINVAL;
    }
    *out = NULL;
    const uint32_t api_version = FI_VERSION(FI_MAJOR_VERSION, FI_MINOR_VERSION);

    cvfi_domain *dom = calloc(1, sizeof(*dom));
    if (!dom) {
        cvfi_set_err(errbuf, errlen, "out of memory");
        return -FI_ENOMEM;
    }
    struct fi_info *hints = NULL;
    struct fi_info *srv_list = NULL;
    struct fi_info *chosen_srv = NULL;
    struct fi_info *chosen_cli = NULL;
    int chosen_mr_mode = 0;
    uint64_t chosen_completion = 0;
    int ret = FI_SUCCESS;

    static const uint64_t completion_candidates[] = {
        FI_DELIVERY_COMPLETE,
        FI_TRANSMIT_COMPLETE,
        FI_INJECT_COMPLETE,
        0,
    };

    dom->node = strdup(node);
    if (!dom->node) {
        cvfi_set_err(errbuf, errlen, "out of memory");
        ret = -FI_ENOMEM;
        goto fail;
    }

    for (size_t mode_idx = 0;
         mode_idx < sizeof(completion_candidates) / sizeof(completion_candidates[0]);
         mode_idx++) {
        uint64_t completion = completion_candidates[mode_idx];
        hints = cvfi_make_hints(node, completion);
        if (!hints) {
            cvfi_set_err(errbuf, errlen, "out of memory");
            ret = -FI_ENOMEM;
            goto fail;
        }

        ret = fi_getinfo(api_version, node, "0", FI_SOURCE, hints, &srv_list);
        if (ret == -FI_ENOMEM) {
            cvfi_set_err(errbuf, errlen, "out of memory");
            goto fail;
        }
        if (ret || !srv_list) {
            fi_freeinfo(hints);
            hints = NULL;
            if (srv_list) {
                fi_freeinfo(srv_list);
                srv_list = NULL;
            }
            continue;
        }

        for (struct fi_info *cand = srv_list; cand; cand = cand->next) {
            int srv_mr = 0;
            if (cvfi_validate_info(cand, completion, &srv_mr)) {
                continue;
            }
            if (cvfi_pin_hints(hints, cand)) {
                ret = -FI_ENOMEM;
                cvfi_set_err(errbuf, errlen, "out of memory");
                goto fail;
            }
            struct fi_info *cli = NULL;
            ret = fi_getinfo(api_version, node, "0", 0, hints, &cli);
            if (ret || !cli) {
                if (cli) {
                    fi_freeinfo(cli);
                }
                continue;
            }
            int cli_mr = 0;
            if (cvfi_validate_info(cli, completion, &cli_mr) ||
                cli_mr != srv_mr || !cvfi_same_provider(cand, cli)) {
                fi_freeinfo(cli);
                continue;
            }
            chosen_srv = fi_dupinfo(cand);
            if (!chosen_srv) {
                fi_freeinfo(cli);
                ret = -FI_ENOMEM;
                cvfi_set_err(errbuf, errlen, "out of memory");
                goto fail;
            }
            chosen_cli = cli;
            chosen_mr_mode = srv_mr;
            chosen_completion = completion;
            ret = FI_SUCCESS;
            break;
        }

        fi_freeinfo(hints);
        hints = NULL;
        fi_freeinfo(srv_list);
        srv_list = NULL;

        if (chosen_srv && chosen_cli) {
            break;
        }
    }

    if (!chosen_srv || !chosen_cli) {
        cvfi_set_err(errbuf, errlen,
                     "no compatible libfabric provider found");
        ret = -FI_ENODATA;
        goto fail;
    }

    dom->srv_info = chosen_srv;
    dom->cli_info = chosen_cli;
    chosen_srv = NULL;
    chosen_cli = NULL;
    dom->mr_mode = chosen_mr_mode;
    dom->tx_completion_flags = chosen_completion;

    size_t srv_key = dom->srv_info->domain_attr->mr_key_size;
    size_t cli_key = dom->cli_info->domain_attr->mr_key_size;
    if (srv_key == 0) {
        dom->mr_key_size = cli_key;
    } else if (cli_key == 0) {
        dom->mr_key_size = srv_key;
    } else {
        dom->mr_key_size = srv_key < cli_key ? srv_key : cli_key;
    }

    size_t srv_inject =
        dom->srv_info->tx_attr ? dom->srv_info->tx_attr->inject_size : 0;
    size_t cli_inject =
        dom->cli_info->tx_attr ? dom->cli_info->tx_attr->inject_size : 0;
    dom->max_inject = srv_inject < cli_inject ? srv_inject : cli_inject;

    ret = fi_fabric(dom->srv_info->fabric_attr, &dom->fabric, NULL);
    if (ret) {
        cvfi_set_err(errbuf, errlen, "fi_fabric failed");
        goto fail;
    }

    ret = fi_domain(dom->fabric, dom->srv_info, &dom->domain, NULL);
    if (ret) {
        cvfi_set_err(errbuf, errlen, "fi_domain failed");
        goto fail;
    }

    *out = dom;
    return FI_SUCCESS;

fail:
    if (hints) {
        fi_freeinfo(hints);
    }
    if (srv_list) {
        fi_freeinfo(srv_list);
    }
    if (chosen_srv) {
        fi_freeinfo(chosen_srv);
    }
    if (chosen_cli) {
        fi_freeinfo(chosen_cli);
    }
    (void)cvfi_domain_close(dom);
    return ret;
}

int cvfi_domain_close(cvfi_domain *dom) {
    if (!dom) {
        return FI_SUCCESS;
    }
    if (dom->domain) {
        int ret = fi_close(&dom->domain->fid);
        if (ret) {
            return ret;
        }
        dom->domain = NULL;
    }
    if (dom->fabric) {
        int ret = fi_close(&dom->fabric->fid);
        if (ret) {
            return ret;
        }
        dom->fabric = NULL;
    }
    fi_freeinfo(dom->cli_info);
    fi_freeinfo(dom->srv_info);
    free(dom->node);
    free(dom);
    return FI_SUCCESS;
}

unsigned int cvfi_domain_mr_mode(const cvfi_domain *dom) {
    return dom ? (unsigned int)dom->mr_mode : 0;
}

int cvfi_domain_uses_virt_addr(const cvfi_domain *dom) {
    return dom && (dom->mr_mode & FI_MR_VIRT_ADDR);
}

size_t cvfi_domain_max_inject(const cvfi_domain *dom) {
    return dom ? dom->max_inject : 0;
}

int cvfi_domain_uses_prov_key(const cvfi_domain *dom) {
    return dom && (dom->mr_mode & FI_MR_PROV_KEY);
}

size_t cvfi_domain_mr_key_size(const cvfi_domain *dom) {
    return dom ? dom->mr_key_size : 0;
}


int cvfi_mr_register(cvfi_domain *dom, void *buf, size_t len, int local_write,
                     int remote_write, int remote_read, uint64_t requested_key,
                     void **mr_out) {
    if (!dom || !dom->domain || !buf || len == 0 || !mr_out) {
        return -FI_EINVAL;
    }
    *mr_out = NULL;

    uint64_t access = FI_SEND | FI_WRITE;
    if (local_write) {
        access |= FI_RECV | FI_READ;
    }
    if (remote_write) {
        access |= FI_REMOTE_WRITE;
    }
    if (remote_read) {
        access |= FI_REMOTE_READ;
    }

    struct fid_mr *mr = NULL;
    int ret = fi_mr_reg(dom->domain, buf, len, access, 0, requested_key, 0, &mr,
                        NULL);
    if (ret) {
        return ret;
    }
    *mr_out = mr;
    return FI_SUCCESS;
}

int cvfi_mr_close(void *mr) {
    if (!mr) {
        return FI_SUCCESS;
    }
    return fi_close((struct fid *)mr);
}

uint64_t cvfi_mr_key(void *mr) {
    if (!mr) {
        return 0;
    }
    return (uint64_t)fi_mr_key((struct fid_mr *)mr);
}

void *cvfi_mr_desc(void *mr) {
    if (!mr) {
        return NULL;
    }
    return fi_mr_desc((struct fid_mr *)mr);
}

static int cvfi_ep_reject_info(cvfi_ep *ep, struct fi_info *info) {
    if (!info) {
        return FI_SUCCESS;
    }
    fid_t handle = info->handle;
    if (ep && ep->pep && handle) {
        int ret = fi_reject(ep->pep, handle, NULL, 0);
        if (ret) {
            return ret;
        }
    }
    fi_freeinfo(info);
    return FI_SUCCESS;
}

static int cvfi_ep_reject_or_retain(cvfi_ep *ep, struct fi_info *info) {
    int ret = cvfi_ep_reject_info(ep, info);
    if (ret) {
        if (ep && !ep->pending_reject) {
            ep->pending_reject = info;
        } else {
            fi_freeinfo(info);
        }
    }
    return ret;
}

static int cvfi_ep_release_pending_reject(cvfi_ep *ep) {
    if (!ep || !ep->pending_reject) {
        return FI_SUCCESS;
    }
    struct fi_info *req = ep->pending_reject;
    ep->pending_reject = NULL;
    int ret = cvfi_ep_reject_info(ep, req);
    if (ret) {
        ep->pending_reject = req;
        return ret;
    }
    return FI_SUCCESS;
}

static int cvfi_ep_release(cvfi_ep *ep) {
    if (!ep) {
        return FI_SUCCESS;
    }
    if (ep->pending_req) {
        struct fi_info *req = ep->pending_req;
        ep->pending_req = NULL;
        int ret = cvfi_ep_reject_info(ep, req);
        if (ret) {
            ep->pending_req = req;
            return ret;
        }
    }
    int reject_ret = cvfi_ep_release_pending_reject(ep);
    if (reject_ret) {
        return reject_ret;
    }
    if (ep->ep) {
        if (ep->state == CVFI_EP_CONNECTED ||
            ep->state == CVFI_EP_CONNECTING ||
            ep->state == CVFI_EP_ACCEPTING) {
            (void)fi_shutdown(ep->ep, 0);
        }
        int ret = fi_close(&ep->ep->fid);
        if (ret) {
            return ret;
        }
        ep->ep = NULL;
    }
    if (ep->pep) {
        int ret = fi_close(&ep->pep->fid);
        if (ret) {
            return ret;
        }
        ep->pep = NULL;
    }
    if (ep->cq) {
        int ret = fi_close(&ep->cq->fid);
        if (ret) {
            return ret;
        }
        ep->cq = NULL;
    }
    if (ep->eq) {
        int ret = fi_close(&ep->eq->fid);
        if (ret) {
            return ret;
        }
        ep->eq = NULL;
    }
    return FI_SUCCESS;
}
int cvfi_ep_create(cvfi_domain *dom, size_t tx_depth, size_t rx_depth,
                   cvfi_ep **out, uint8_t *addr, size_t addr_cap,
                   size_t *addr_len) {
    if (!dom || !dom->domain || !dom->fabric || !dom->srv_info || !out ||
        tx_depth == 0 || rx_depth == 0 || !addr || !addr_len) {
        return -FI_EINVAL;
    }
    if (tx_depth > UINT32_MAX || rx_depth > UINT32_MAX) {
        return -FI_EINVAL;
    }
    uint64_t cq_size64 = (uint64_t)tx_depth + (uint64_t)rx_depth + 16;
    if (cq_size64 > UINT32_MAX) {
        return -FI_EINVAL;
    }
    *out = NULL;
    *addr_len = 0;

    cvfi_ep *ep = calloc(1, sizeof(*ep));
    if (!ep) {
        return -FI_ENOMEM;
    }
    ep->dom = dom;
    ep->tx_depth = tx_depth;
    ep->rx_depth = rx_depth;
    ep->state = CVFI_EP_LISTENING;

    size_t cq_size = (size_t)cq_size64;
    if (cq_size < 64) {
        cq_size = 64;
    }
    struct fi_cq_attr cq_attr;
    memset(&cq_attr, 0, sizeof(cq_attr));
    cq_attr.size = (uint32_t)cq_size;
    cq_attr.format = FI_CQ_FORMAT_MSG;
    cq_attr.wait_obj = FI_WAIT_NONE;
    int ret = fi_cq_open(dom->domain, &cq_attr, &ep->cq, NULL);
    if (ret) {
        goto fail;
    }

    struct fi_eq_attr eq_attr;
    memset(&eq_attr, 0, sizeof(eq_attr));
    eq_attr.size = 64;
    eq_attr.wait_obj = FI_WAIT_NONE;
    ret = fi_eq_open(dom->fabric, &eq_attr, &ep->eq, NULL);
    if (ret) {
        goto fail;
    }

    ret = fi_passive_ep(dom->fabric, dom->srv_info, &ep->pep, NULL);
    if (ret) {
        goto fail;
    }
    ret = fi_pep_bind(ep->pep, &ep->eq->fid, 0);
    if (ret) {
        goto fail;
    }
    ret = fi_listen(ep->pep);
    if (ret) {
        goto fail;
    }

    size_t len = sizeof(ep->local_addr.bytes);
    ret = fi_getname(&ep->pep->fid, ep->local_addr.bytes, &len);
    if (ret) {
        goto fail;
    }
    if (len > sizeof(ep->local_addr.bytes) || len > addr_cap) {
        ret = -FI_ETOOSMALL;
        goto fail;
    }
    ep->local_addr_len = len;
    memcpy(addr, ep->local_addr.bytes, len);
    *addr_len = len;
    *out = ep;
    return FI_SUCCESS;

fail:
    {
        int release_ret = cvfi_ep_release(ep);
        if (release_ret) {
            return release_ret;
        }
    }
    free(ep);
    return ret;
}

int cvfi_ep_local_addr(cvfi_ep *ep, uint8_t *addr, size_t *len) {
    if (!ep || !addr || !len) {
        return -FI_EINVAL;
    }
    if (ep->ep) {
        return fi_getname(&ep->ep->fid, addr, len);
    }
    if (ep->pep) {
        return fi_getname(&ep->pep->fid, addr, len);
    }
    return -FI_ENOTCONN;
}

int cvfi_ep_getpeer(cvfi_ep *ep, uint8_t *addr, size_t *len) {
    if (!ep || !addr || !len) {
        return -FI_EINVAL;
    }
    if (!ep->ep) {
        return -FI_ENOTCONN;
    }
    return fi_getpeer(ep->ep, addr, len);
}

int cvfi_ep_connect(cvfi_ep *ep, const uint8_t *remote, size_t remote_len) {
    if (!ep || !ep->pep || ep->state != CVFI_EP_LISTENING || !remote ||
        !cvfi_addr_valid(remote, remote_len)) {
        return -FI_EINVAL;
    }
    if (!ep->dom || !ep->dom->domain || !ep->dom->cli_info) {
        return -FI_EINVAL;
    }

    int port = cvfi_addr_port(ep->local_addr.bytes, ep->local_addr_len);
    if (port <= 0) {
        return -FI_EINVAL;
    }

    struct fi_info *info = fi_dupinfo(ep->dom->cli_info);
    if (!info) {
        return -FI_ENOMEM;
    }
    if (!info->tx_attr || !info->rx_attr || !info->src_addr ||
        info->src_addrlen == 0) {
        fi_freeinfo(info);
        return -FI_EINVAL;
    }
    int pr = cvfi_patch_port(info->src_addr, info->src_addrlen, port);
    if (pr) {
        fi_freeinfo(info);
        return pr;
    }
    int remote_port = cvfi_addr_port(remote, remote_len);
    if (remote_port <= 0) {
        fi_freeinfo(info);
        return -FI_EINVAL;
    }
    if (info->dest_addr && info->dest_addrlen > 0) {
        pr = cvfi_patch_port(info->dest_addr, info->dest_addrlen, remote_port);
        if (pr) {
            fi_freeinfo(info);
            return pr;
        }
    }

    int pep_ret = fi_close(&ep->pep->fid);
    if (pep_ret) {
        fi_freeinfo(info);
        return pep_ret;
    }
    ep->pep = NULL;

    info->tx_attr->size = (uint32_t)ep->tx_depth;
    info->rx_attr->size = (uint32_t)ep->rx_depth;

    struct fid_ep *new_ep = NULL;
    int ret = fi_endpoint(ep->dom->domain, info, &new_ep, NULL);
    fi_freeinfo(info);
    if (ret) {
        ep->state = CVFI_EP_CLOSED;
        return ret;
    }
    ep->ep = new_ep;
    ret = fi_ep_bind(ep->ep, &ep->cq->fid, FI_TRANSMIT | FI_RECV);
    if (!ret) {
        ret = fi_ep_bind(ep->ep, &ep->eq->fid, 0);
    }
    if (!ret) {
        ret = fi_enable(ep->ep);
    }
    if (!ret) {
        ret = fi_connect(ep->ep, remote, NULL, 0);
    }
    if (ret) {
        int close_ret = fi_close(&ep->ep->fid);
        if (close_ret) {
            return close_ret;
        }
        ep->ep = NULL;
        ep->state = CVFI_EP_CLOSED;
        return ret;
    }
    ep->state = CVFI_EP_CONNECTING;
    return FI_SUCCESS;
}

static int cvfi_ep_drain_eq(cvfi_ep *ep) {
    if (!ep || !ep->eq) {
        return FI_SUCCESS;
    }
    for (;;) {
        union {
            struct fi_eq_cm_entry cm;
            struct fi_eq_err_entry err;
            char pad[256];
        } buf;
        memset(&buf, 0, sizeof(buf));
        uint32_t ev = 0;
        ssize_t n = fi_eq_read(ep->eq, &ev, &buf, sizeof(buf), 0);
        if (n == -FI_EAVAIL) {
            struct fi_eq_err_entry ee;
            memset(&ee, 0, sizeof(ee));
            ssize_t er = fi_eq_readerr(ep->eq, &ee, 0);
            if (er == -FI_EAGAIN) {
                return FI_SUCCESS;
            }
            if (er < 0) {
                return (int)er;
            }
            continue;
        }
        if (n == -FI_EAGAIN) {
            return FI_SUCCESS;
        }
        if (n < 0) {
            return (int)n;
        }
        if (n == 0) {
            return FI_SUCCESS;
        }
        if (ev == FI_CONNREQ && buf.cm.info) {
            int ret = cvfi_ep_reject_or_retain(ep, buf.cm.info);
            if (ret) {
                return ret;
            }
        }
    }
}

static int cvfi_ep_release_pending_req(cvfi_ep *ep) {
    if (!ep) {
        return FI_SUCCESS;
    }
    if (ep->pending_req) {
        struct fi_info *req = ep->pending_req;
        ep->pending_req = NULL;
        int ret = cvfi_ep_reject_info(ep, req);
        if (ret) {
            ep->pending_req = req;
            return ret;
        }
    }
    return cvfi_ep_release_pending_reject(ep);
}

int cvfi_ep_relisten(cvfi_ep *ep, int keep_port) {
    if (!ep || !ep->dom || !ep->dom->fabric || !ep->dom->srv_info ||
        !ep->eq) {
        return -FI_EINVAL;
    }
    int reject_ret = cvfi_ep_release_pending_reject(ep);
    if (reject_ret) {
        return reject_ret;
    }
    if (keep_port && ep->pep) {
        if (ep->ep) {
            if (ep->state == CVFI_EP_CONNECTED ||
                ep->state == CVFI_EP_CONNECTING ||
                ep->state == CVFI_EP_ACCEPTING) {
                (void)fi_shutdown(ep->ep, 0);
            }
            int ret = fi_close(&ep->ep->fid);
            if (ret) {
                return ret;
            }
            ep->ep = NULL;
        }
        ep->pending_cq_err = 0;
        ep->state = CVFI_EP_LISTENING;
        return FI_SUCCESS;
    }
    if (ep->ep) {
        if (ep->state == CVFI_EP_CONNECTED ||
            ep->state == CVFI_EP_CONNECTING ||
            ep->state == CVFI_EP_ACCEPTING) {
            (void)fi_shutdown(ep->ep, 0);
        }
        int ret = fi_close(&ep->ep->fid);
        if (ret) {
            return ret;
        }
        ep->ep = NULL;
    }
    int pending_ret = cvfi_ep_release_pending_req(ep);
    if (pending_ret) {
        return pending_ret;
    }
    int drain_ret = cvfi_ep_drain_eq(ep);
    if (drain_ret) {
        return drain_ret;
    }
    if (ep->pep) {
        int ret = fi_close(&ep->pep->fid);
        if (ret) {
            return ret;
        }
        ep->pep = NULL;
    }
    ep->pending_cq_err = 0;

    int old_port = cvfi_addr_port(ep->local_addr.bytes, ep->local_addr_len);
    struct fi_info *info = fi_dupinfo(ep->dom->srv_info);
    if (!info) {
        return -FI_ENOMEM;
    }
    if (keep_port && old_port > 0 && info->src_addr &&
        info->src_addrlen > 0) {
        int pr = cvfi_patch_port(info->src_addr, info->src_addrlen, old_port);
        if (pr) {
            fi_freeinfo(info);
            return pr;
        }
    }
    struct fid_pep *new_pep = NULL;
    int ret = fi_passive_ep(ep->dom->fabric, info, &new_pep, NULL);
    fi_freeinfo(info);
    if (ret) {
        return ret;
    }
    ep->pep = new_pep;
    ret = fi_pep_bind(ep->pep, &ep->eq->fid, 0);
    if (!ret) {
        ret = fi_listen(ep->pep);
    }
    if (ret) {
        int close_ret = fi_close(&ep->pep->fid);
        if (close_ret) {
            return close_ret;
        }
        ep->pep = NULL;
        return ret;
    }
    union cvfi_addr_buf addr;
    memset(&addr, 0, sizeof(addr));
    size_t len = sizeof(addr.bytes);
    ret = fi_getname(&ep->pep->fid, addr.bytes, &len);
    if (ret) {
        int close_ret = fi_close(&ep->pep->fid);
        if (close_ret) {
            return close_ret;
        }
        ep->pep = NULL;
        return ret;
    }
    if (len > sizeof(ep->local_addr.bytes)) {
        int close_ret = fi_close(&ep->pep->fid);
        if (close_ret) {
            return close_ret;
        }
        ep->pep = NULL;
        return -FI_ETOOSMALL;
    }
    if (len != ep->local_addr_len ||
        memcmp(addr.bytes, ep->local_addr.bytes, len) != 0) {
        memcpy(ep->local_addr.bytes, addr.bytes, len);
        ep->local_addr_len = len;
    }
    ep->state = CVFI_EP_LISTENING;
    return FI_SUCCESS;
}

static int cvfi_ep_begin_accept(cvfi_ep *ep, struct fi_info *cinfo,
                               cvfi_eq_event *out) {
    if (!cinfo) {
        return 0;
    }
    if (ep->state != CVFI_EP_LISTENING || ep->ep != NULL) {
        (void)cvfi_ep_reject_or_retain(ep, cinfo);
        return 0;
    }

    if (cinfo->tx_attr) {
        cinfo->tx_attr->size = (uint32_t)ep->tx_depth;
    }
    if (cinfo->rx_attr) {
        cinfo->rx_attr->size = (uint32_t)ep->rx_depth;
    }
    struct fid_ep *new_ep = NULL;
    int ret = fi_endpoint(ep->dom->domain, cinfo, &new_ep, NULL);
    if (!ret) {
        ep->ep = new_ep;
        ret = fi_ep_bind(ep->ep, &ep->cq->fid, FI_TRANSMIT | FI_RECV);
    }
    if (!ret) {
        ret = fi_ep_bind(ep->ep, &ep->eq->fid, 0);
    }
    if (!ret) {
        ret = fi_enable(ep->ep);
    }
    if (!ret) {
        ret = fi_accept(ep->ep, NULL, 0);
    }
    if (ret) {
        int close_ret = FI_SUCCESS;
        if (ep->ep) {
            close_ret = fi_close(&ep->ep->fid);
            if (!close_ret) {
                ep->ep = NULL;
            }
        }
        int reject_ret = cvfi_ep_reject_or_retain(ep, cinfo);
        ep->state = CVFI_EP_LISTENING;
        out->type = CVFI_EVENT_ERROR;
        if (close_ret) {
            out->err = -close_ret;
        } else if (reject_ret) {
            out->err = -reject_ret;
        } else {
            out->err = -ret;
        }
        return 1;
    }
    fi_freeinfo(cinfo);
    ep->state = CVFI_EP_ACCEPTING;
    out->type = CVFI_EVENT_CONNREQ_ACCEPTED;
    return 1;
}

int cvfi_ep_poll_eq(cvfi_ep *ep, cvfi_eq_event *out) {
    if (!ep || !out) {
        return -FI_EINVAL;
    }
    out->type = CVFI_EVENT_NONE;
    out->err = 0;
    if (!ep->eq) {
        return -FI_ENOTCONN;
    }

    for (int iter = 0; iter < 16; iter++) {
        if (ep->pending_req && ep->state == CVFI_EP_LISTENING &&
            ep->ep == NULL) {
            struct fi_info *pending = ep->pending_req;
            ep->pending_req = NULL;
            if (cvfi_ep_begin_accept(ep, pending, out)) {
                return 1;
            }
            continue;
        }
        union {
            struct fi_eq_cm_entry cm;
            struct fi_eq_err_entry err;
            char pad[256];
        } buf;
        memset(&buf, 0, sizeof(buf));
        uint32_t ev = 0;
        ssize_t n = fi_eq_read(ep->eq, &ev, &buf, sizeof(buf), 0);
        if (n == -FI_EAGAIN) {
            return 0;
        }
        if (n == -FI_EAVAIL) {
            struct fi_eq_err_entry ee;
            memset(&ee, 0, sizeof(ee));
            ssize_t er = fi_eq_readerr(ep->eq, &ee, 0);
            if (er == -FI_EAGAIN) {
                return 0;
            }
            if (er < 0) {
                return (int)er;
            }
            if (ep->state == CVFI_EP_LISTENING) {
                continue;
            }
            ep->state = CVFI_EP_DISCONNECTED;
            out->type = CVFI_EVENT_ERROR;
            out->err = ee.err ? ee.err : FI_EOTHER;
            return 1;
        }
        if (n < 0) {
            return (int)n;
        }
        if (n == 0) {
            continue;
        }

        switch (ev) {
        case FI_CONNREQ: {
            struct fi_info *cinfo = buf.cm.info;
            if (!cinfo) {
                continue;
            }
            if (ep->state == CVFI_EP_ACCEPTING && ep->ep != NULL) {
                if (!ep->pending_req) {
                    ep->pending_req = cinfo;
                } else {
                    (void)cvfi_ep_reject_or_retain(ep, cinfo);
                }
                continue;
            }
            cvfi_ep_begin_accept(ep, cinfo, out);
            return 1;
        }
        case FI_CONNECTED:
            if (ep->state == CVFI_EP_CONNECTING ||
                ep->state == CVFI_EP_ACCEPTING) {
                ep->state = CVFI_EP_CONNECTED;
                out->type = CVFI_EVENT_CONNECTED;
                return 1;
            }
            continue;
        case FI_SHUTDOWN:
            if (ep->state == CVFI_EP_LISTENING) {
                continue;
            }
            ep->state = CVFI_EP_DISCONNECTED;
            out->type = CVFI_EVENT_SHUTDOWN;
            out->err = 0;
            return 1;
        default:
            continue;
        }
    }
    return 0;
}

int cvfi_ep_poll_cq(cvfi_ep *ep, cvfi_cq_entry *out, size_t max_entries) {
    if (!ep || !ep->cq || !out) {
        return -FI_EINVAL;
    }
    if (ep->pending_cq_err) {
        int err = ep->pending_cq_err;
        ep->pending_cq_err = 0;
        return err;
    }
    size_t count = 0;
    while (count < max_entries) {
        size_t room = max_entries - count;
        size_t chunk = room < 32 ? room : 32;
        struct fi_cq_msg_entry entries[32];
        memset(entries, 0, sizeof(entries));
        ssize_t n = fi_cq_read(ep->cq, entries, chunk);
        if (n > 0) {
            for (ssize_t i = 0; i < n; i++) {
                out[count].ctx = entries[i].op_context;
                out[count].len = entries[i].len;
                out[count].is_error = 0;
                out[count].err = 0;
                count++;
            }
            if ((size_t)n < chunk) {
                break;
            }
            continue;
        }
        if (n == -FI_EAGAIN) {
            break;
        }
        if (n == -FI_EAVAIL) {
            struct fi_cq_err_entry ee;
            memset(&ee, 0, sizeof(ee));
            ssize_t er = fi_cq_readerr(ep->cq, &ee, 0);
            if (er > 0) {
                out[count].ctx = ee.op_context;
                out[count].len = ee.len;
                out[count].is_error = 1;
                out[count].err = ee.err ? ee.err : FI_EOTHER;
                count++;
                continue;
            }
            if (er == -FI_EAGAIN) {
                break;
            }
            int err = er < 0 ? (int)er : -FI_EOTHER;
            if (count > 0) {
                ep->pending_cq_err = err;
                break;
            }
            return err;
        }
        if (n < 0) {
            if (count > 0) {
                ep->pending_cq_err = (int)n;
                break;
            }
            return (int)n;
        }
        break;
    }
    return (int)count;
}

static int cvfi_ep_ready(cvfi_ep *ep) {
    return ep && ep->ep && ep->state == CVFI_EP_CONNECTED;
}

int cvfi_ep_post_send(cvfi_ep *ep, const void *buf, size_t len, void *desc,
                      void *ctx) {
    if (!cvfi_ep_ready(ep)) {
        return -FI_ENOTCONN;
    }
    return fi_send(ep->ep, buf, len, desc, FI_ADDR_UNSPEC, ctx);
}

int cvfi_ep_post_recv(cvfi_ep *ep, void *buf, size_t len, void *desc,
                      void *ctx) {
    if (!cvfi_ep_ready(ep)) {
        return -FI_ENOTCONN;
    }
    return fi_recv(ep->ep, buf, len, desc, FI_ADDR_UNSPEC, ctx);
}

int cvfi_ep_post_write(cvfi_ep *ep, const void *buf, size_t len, void *desc,
                       uint64_t remote_addr, uint64_t remote_key, void *ctx) {
    if (!cvfi_ep_ready(ep)) {
        return -FI_ENOTCONN;
    }
    struct iovec iov;
    iov.iov_base = (void *)buf;
    iov.iov_len = len;
    void *desc_arr[1] = {desc};
    struct fi_rma_iov rma_iov;
    rma_iov.addr = remote_addr;
    rma_iov.len = len;
    rma_iov.key = remote_key;
    struct fi_msg_rma msg;
    memset(&msg, 0, sizeof(msg));
    msg.msg_iov = &iov;
    msg.desc = desc_arr;
    msg.iov_count = 1;
    msg.addr = FI_ADDR_UNSPEC;
    msg.rma_iov = &rma_iov;
    msg.rma_iov_count = 1;
    msg.context = ctx;
    return fi_writemsg(ep->ep, &msg, ep->dom->tx_completion_flags);
}

int cvfi_ep_post_read(cvfi_ep *ep, void *buf, size_t len, void *desc,
                      uint64_t remote_addr, uint64_t remote_key, void *ctx) {
    if (!cvfi_ep_ready(ep)) {
        return -FI_ENOTCONN;
    }
    return fi_read(ep->ep, buf, len, desc, FI_ADDR_UNSPEC, remote_addr,
                   remote_key, ctx);
}

int cvfi_ep_post_inject_write(cvfi_ep *ep, const uint8_t *buf, size_t len,
                              uint64_t remote_addr, uint64_t remote_key,
                              void *ctx) {
    if (!cvfi_ep_ready(ep)) {
        return -FI_ENOTCONN;
    }
    struct iovec iov;
    iov.iov_base = (void *)buf;
    iov.iov_len = len;
    void *desc_arr[1] = {NULL};
    struct fi_rma_iov rma_iov;
    rma_iov.addr = remote_addr;
    rma_iov.len = len;
    rma_iov.key = remote_key;
    struct fi_msg_rma msg;
    memset(&msg, 0, sizeof(msg));
    msg.msg_iov = &iov;
    msg.desc = desc_arr;
    msg.iov_count = 1;
    msg.addr = FI_ADDR_UNSPEC;
    msg.rma_iov = &rma_iov;
    msg.rma_iov_count = 1;
    msg.context = ctx;
    return fi_writemsg(ep->ep, &msg, FI_INJECT | ep->dom->tx_completion_flags);
}

int cvfi_ep_close(cvfi_ep *ep) {
    if (!ep) {
        return FI_SUCCESS;
    }
    int pending_ret = cvfi_ep_release_pending_req(ep);
    if (pending_ret) {
        return pending_ret;
    }
    if (ep->ep) {
        if (ep->state == CVFI_EP_CONNECTED ||
            ep->state == CVFI_EP_CONNECTING ||
            ep->state == CVFI_EP_ACCEPTING) {
            fi_shutdown(ep->ep, 0);
        }
        int ret = fi_close(&ep->ep->fid);
        if (ret) {
            return ret;
        }
        ep->ep = NULL;
    }
    int drain_ret = cvfi_ep_drain_eq(ep);
    if (drain_ret) {
        return drain_ret;
    }
    if (ep->pep) {
        int ret = fi_close(&ep->pep->fid);
        if (ret) {
            return ret;
        }
        ep->pep = NULL;
    }
    if (ep->cq) {
        int ret = fi_close(&ep->cq->fid);
        if (ret) {
            return ret;
        }
        ep->cq = NULL;
    }
    if (ep->eq) {
        int ret = fi_close(&ep->eq->fid);
        if (ret) {
            return ret;
        }
        ep->eq = NULL;
    }
    free(ep);
    return FI_SUCCESS;
}

int cvfi_error_kind(int fi_err) {
    if (fi_err < 0) {
        fi_err = fi_err == INT_MIN ? INT_MAX : -fi_err;
    }
    if (fi_err == 0) {
        return CVFI_ERR_OK;
    }
    if (fi_err == ENOSYS || fi_err == EOPNOTSUPP || fi_err == FI_EOPNOTSUPP ||
        fi_err == ENOTSUP || fi_err == EPROTONOSUPPORT ||
        fi_err == EAFNOSUPPORT || fi_err == FI_ENODATA) {
        return CVFI_ERR_UNSUPPORTED;
    }
    if (fi_err == EINVAL || fi_err == EBADF || fi_err == FI_ETOOSMALL ||
        fi_err == FI_EBADFLAGS || fi_err == FI_ETRUNC || fi_err == FI_ENOKEY ||
        fi_err == FI_ENORX || fi_err == FI_ENOCQ || fi_err == FI_ENOEQ ||
        fi_err == FI_EDOMAIN || fi_err == FI_EOPBADSTATE ||
        fi_err == FI_ENOENT) {
        return CVFI_ERR_INVALID_CONFIG;
    }
    if (fi_err == ENOMEM || fi_err == FI_ENOMEM) {
        return CVFI_ERR_MEMORY;
    }
    if (fi_err == EACCES || fi_err == EPERM || fi_err == FI_EACCES ||
        fi_err == FI_EPERM) {
        return CVFI_ERR_PERMISSION_DENIED;
    }
    if (fi_err == ENOTCONN || fi_err == ECONNREFUSED || fi_err == ECONNRESET ||
        fi_err == ECANCELED || fi_err == ESHUTDOWN || fi_err == EPIPE ||
        fi_err == ECONNABORTED || fi_err == EISCONN || fi_err == EALREADY ||
        fi_err == ENETUNREACH || fi_err == EHOSTUNREACH ||
        fi_err == EADDRNOTAVAIL || fi_err == FI_EISCONN ||
        fi_err == FI_EALREADY || fi_err == FI_ENOAV ||
        fi_err == FI_ECONNREFUSED || fi_err == FI_ECONNRESET) {
        return CVFI_ERR_NOT_CONNECTED;
    }
    if (fi_err == EAGAIN || fi_err == EWOULDBLOCK || fi_err == ENOBUFS ||
        fi_err == FI_EAGAIN || fi_err == FI_EOVERRUN) {
        return CVFI_ERR_QUEUE_FULL;
    }
    if (fi_err == ETIMEDOUT || fi_err == FI_ETIMEDOUT) {
        return CVFI_ERR_TIMEOUT;
    }
    return CVFI_ERR_IO;
}

void cvfi_error_message(int fi_err, char *buf, size_t len) {
    if (!buf || len == 0) {
        return;
    }
    if (fi_err < 0) {
        fi_err = fi_err == INT_MIN ? INT_MAX : -fi_err;
    }
    const char *msg = fi_strerror(fi_err);
    if (!msg || !*msg) {
        msg = strerror(fi_err);
    }
    if (!msg || !*msg) {
        msg = "unknown libfabric error";
    }
    snprintf(buf, len, "%s", msg);
}
