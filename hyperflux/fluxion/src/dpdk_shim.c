#include <stdint.h>
#include <string.h>

#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_mbuf.h>

#define HF_DPDK_FRAME_CAPACITY 2048
#define HF_DPDK_BURST 32
#define HF_DPDK_NB_MBUF 8191
#define HF_DPDK_MEMPOOL_CACHE 256

struct hf_dpdk_frame {
    uint16_t len;
    uint16_t flags;
    uint8_t data[HF_DPDK_FRAME_CAPACITY];
};

struct hf_dpdk_frame_ref {
    const uint8_t *data;
    uint16_t len;
    uint16_t flags;
};

static struct rte_mempool *hf_pool;
static uint16_t hf_port_id;
static int hf_initialized;

int hf_dpdk_init(int argc, char **argv, uint16_t port_id, uint16_t rx_desc, uint16_t tx_desc) {
    if (hf_initialized) {
        return 0;
    }

    int ret = rte_eal_init(argc, argv);
    if (ret < 0) {
        return ret;
    }

    if (!rte_eth_dev_is_valid_port(port_id)) {
        return -1;
    }

    hf_pool = rte_pktmbuf_pool_create(
        "hf_dpdk_pool",
        HF_DPDK_NB_MBUF,
        HF_DPDK_MEMPOOL_CACHE,
        0,
        RTE_MBUF_DEFAULT_BUF_SIZE,
        rte_socket_id());
    if (hf_pool == NULL) {
        return -2;
    }

    struct rte_eth_conf port_conf;
    memset(&port_conf, 0, sizeof(port_conf));
    ret = rte_eth_dev_configure(port_id, 1, 1, &port_conf);
    if (ret < 0) {
        return ret;
    }

    ret = rte_eth_rx_queue_setup(port_id, 0, rx_desc, rte_eth_dev_socket_id(port_id), NULL, hf_pool);
    if (ret < 0) {
        return ret;
    }

    ret = rte_eth_tx_queue_setup(port_id, 0, tx_desc, rte_eth_dev_socket_id(port_id), NULL);
    if (ret < 0) {
        return ret;
    }

    ret = rte_eth_dev_start(port_id);
    if (ret < 0) {
        return ret;
    }

    rte_eth_promiscuous_enable(port_id);
    hf_port_id = port_id;
    hf_initialized = 1;
    return 0;
}

uint16_t hf_dpdk_rx_burst(struct hf_dpdk_frame *frames, uint16_t max_frames) {
    if (!hf_initialized || max_frames == 0) {
        return 0;
    }

    struct rte_mbuf *bufs[HF_DPDK_BURST];
    uint16_t limit = max_frames < HF_DPDK_BURST ? max_frames : HF_DPDK_BURST;
    uint16_t n = rte_eth_rx_burst(hf_port_id, 0, bufs, limit);
    for (uint16_t i = 0; i < n; i++) {
        uint16_t len = rte_pktmbuf_pkt_len(bufs[i]);
        if (len > HF_DPDK_FRAME_CAPACITY) {
            len = HF_DPDK_FRAME_CAPACITY;
            frames[i].flags = 1;
        } else {
            frames[i].flags = 0;
        }
        frames[i].len = len;
        const void *src = rte_pktmbuf_read(bufs[i], 0, len, frames[i].data);
        if (src != NULL && src != frames[i].data) {
            memcpy(frames[i].data, src, len);
        }
        rte_pktmbuf_free(bufs[i]);
    }
    return n;
}

uint16_t hf_dpdk_tx_burst_refs(const struct hf_dpdk_frame_ref *frames, uint16_t n_frames) {
    if (!hf_initialized || n_frames == 0) {
        return 0;
    }

    struct rte_mbuf *bufs[HF_DPDK_BURST];
    uint16_t n = n_frames < HF_DPDK_BURST ? n_frames : HF_DPDK_BURST;
    uint16_t prepared = 0;
    for (; prepared < n; prepared++) {
        uint16_t len = frames[prepared].len;
        if (len > HF_DPDK_FRAME_CAPACITY) {
            len = HF_DPDK_FRAME_CAPACITY;
        }
        struct rte_mbuf *mbuf = rte_pktmbuf_alloc(hf_pool);
        if (mbuf == NULL) {
            break;
        }
        void *dst = rte_pktmbuf_append(mbuf, len);
        if (dst == NULL) {
            rte_pktmbuf_free(mbuf);
            break;
        }
        memcpy(dst, frames[prepared].data, len);
        bufs[prepared] = mbuf;
    }

    uint16_t sent = rte_eth_tx_burst(hf_port_id, 0, bufs, prepared);
    for (uint16_t i = sent; i < prepared; i++) {
        rte_pktmbuf_free(bufs[i]);
    }
    return sent;
}

uint16_t hf_dpdk_tx_burst(const struct hf_dpdk_frame *frames, uint16_t n_frames) {
    struct hf_dpdk_frame_ref refs[HF_DPDK_BURST];
    uint16_t n = n_frames < HF_DPDK_BURST ? n_frames : HF_DPDK_BURST;
    for (uint16_t i = 0; i < n; i++) {
        refs[i].data = frames[i].data;
        refs[i].len = frames[i].len;
        refs[i].flags = frames[i].flags;
    }
    return hf_dpdk_tx_burst_refs(refs, n);
}

void hf_dpdk_shutdown(void) {
    if (!hf_initialized) {
        return;
    }
    rte_eth_dev_stop(hf_port_id);
    rte_eth_dev_close(hf_port_id);
    rte_eal_cleanup();
    hf_pool = NULL;
    hf_initialized = 0;
}
