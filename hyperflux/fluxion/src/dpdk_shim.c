#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <rte_eal.h>
#include <rte_ethdev.h>
#include <rte_ether.h>
#include <rte_mbuf.h>
#include <rte_mempool.h>

#define HF_DPDK_FRAME_CAPACITY 9280
#define HF_DPDK_BURST 32
#define HF_DPDK_NB_MBUF 8191
#define HF_DPDK_MEMPOOL_CACHE 256
#define HF_DPDK_DRIVER_NAME_LEN 64
#define HF_DPDK_FRAME_FLAG_TRUNCATED 1
#define HF_DPDK_FRAME_FLAG_SCRATCH_COPIED 2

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

typedef void (*hf_dpdk_rx_burst_refs_cb)(
    const struct hf_dpdk_frame_ref *frames,
    uint16_t n_frames,
    void *ctx);

struct hf_dpdk_port_info {
    uint16_t port_id;
    uint16_t mtu;
    uint16_t rx_desc;
    uint16_t tx_desc;
    uint16_t rx_queues;
    uint16_t tx_queues;
    uint8_t mac[6];
    char driver_name[HF_DPDK_DRIVER_NAME_LEN];
};

struct hf_dpdk_eth_stats {
    uint64_t rx_packets;
    uint64_t tx_packets;
    uint64_t rx_bytes;
    uint64_t tx_bytes;
    uint64_t rx_missed;
    uint64_t rx_errors;
    uint64_t tx_errors;
    uint64_t rx_nombuf;
};

static struct rte_mempool *hf_pool;
static uint16_t hf_port_id;
static uint16_t hf_mtu;
static uint16_t hf_rx_desc;
static uint16_t hf_tx_desc;
static uint16_t hf_rx_queues;
static uint16_t hf_tx_queues;
static uint16_t hf_frame_capacity;
static char hf_driver_name[HF_DPDK_DRIVER_NAME_LEN];
static uint8_t hf_mac[6];
static uint8_t hf_rx_ref_scratch[HF_DPDK_BURST][HF_DPDK_FRAME_CAPACITY];
static int hf_initialized;

static void hf_dpdk_reset_state(void) {
    hf_pool = NULL;
    hf_port_id = 0;
    hf_mtu = 0;
    hf_rx_desc = 0;
    hf_tx_desc = 0;
    hf_rx_queues = 0;
    hf_tx_queues = 0;
    hf_frame_capacity = 0;
    memset(hf_driver_name, 0, sizeof(hf_driver_name));
    memset(hf_mac, 0, sizeof(hf_mac));
    hf_initialized = 0;
}

static void hf_dpdk_cleanup_failed_init(uint16_t port_id, int eal_ready, int port_configured) {
    if (port_configured) {
        rte_eth_dev_close(port_id);
    }
    if (hf_pool != NULL) {
        rte_mempool_free(hf_pool);
    }
    if (eal_ready) {
        rte_eal_cleanup();
    }
    hf_dpdk_reset_state();
}

int hf_dpdk_init(
    int argc,
    char **argv,
    uint16_t port_id,
    uint16_t rx_desc,
    uint16_t tx_desc,
    uint16_t mtu) {
    if (hf_initialized) {
        return -16;
    }

    int ret = rte_eal_init(argc, argv);
    if (ret < 0) {
        return ret;
    }

    if (!rte_eth_dev_is_valid_port(port_id)) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 0);
        return -1;
    }

    uint32_t frame_capacity = (uint32_t)mtu + RTE_ETHER_HDR_LEN;
    if (frame_capacity == 0 || frame_capacity > HF_DPDK_FRAME_CAPACITY) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 0);
        return -EINVAL;
    }
    uint32_t data_room_size_u32 = RTE_PKTMBUF_HEADROOM + frame_capacity + RTE_ETHER_CRC_LEN;
    if (data_room_size_u32 < RTE_MBUF_DEFAULT_BUF_SIZE) {
        data_room_size_u32 = RTE_MBUF_DEFAULT_BUF_SIZE;
    }
    uint16_t data_room_size = (uint16_t)data_room_size_u32;

    struct rte_eth_dev_info dev_info;
    memset(&dev_info, 0, sizeof(dev_info));
    ret = rte_eth_dev_info_get(port_id, &dev_info);
    if (ret < 0) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 0);
        return ret;
    }

    hf_pool = rte_pktmbuf_pool_create(
        "hf_dpdk_pool",
        HF_DPDK_NB_MBUF,
        HF_DPDK_MEMPOOL_CACHE,
        0,
        data_room_size,
        rte_socket_id());
    if (hf_pool == NULL) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 0);
        return -2;
    }

    struct rte_eth_conf port_conf;
    memset(&port_conf, 0, sizeof(port_conf));
    port_conf.rxmode.mtu = mtu;
    ret = rte_eth_dev_configure(port_id, 1, 1, &port_conf);
    if (ret < 0) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 0);
        return ret;
    }

    ret = rte_eth_dev_adjust_nb_rx_tx_desc(port_id, &rx_desc, &tx_desc);
    if (ret < 0) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 1);
        return ret;
    }

    struct rte_eth_rxconf rxconf = dev_info.default_rxconf;
    if (rx_desc >= 128) {
        rxconf.rx_free_thresh = 64;
    }

    ret = rte_eth_rx_queue_setup(
        port_id, 0, rx_desc, rte_eth_dev_socket_id(port_id), &rxconf, hf_pool);
    if (ret < 0) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 1);
        return ret;
    }

    struct rte_eth_txconf txconf = dev_info.default_txconf;
    if (tx_desc >= 128) {
        txconf.tx_rs_thresh = 64;
        txconf.tx_free_thresh = 64;
    }

    ret = rte_eth_tx_queue_setup(port_id, 0, tx_desc, rte_eth_dev_socket_id(port_id), &txconf);
    if (ret < 0) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 1);
        return ret;
    }

    ret = rte_eth_dev_start(port_id);
    if (ret < 0) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 1);
        return ret;
    }

    rte_eth_promiscuous_enable(port_id);

    uint16_t actual_mtu = 0;
    ret = rte_eth_dev_get_mtu(port_id, &actual_mtu);
    if (ret < 0) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 1);
        return ret;
    }
    if (actual_mtu != mtu) {
        hf_dpdk_cleanup_failed_init(port_id, 1, 1);
        return -EINVAL;
    }

    struct rte_ether_addr mac;
    memset(&mac, 0, sizeof(mac));
    rte_eth_macaddr_get(port_id, &mac);
    memcpy(hf_mac, mac.addr_bytes, sizeof(hf_mac));
    memset(hf_driver_name, 0, sizeof(hf_driver_name));
    if (dev_info.driver_name != NULL) {
        snprintf(hf_driver_name, sizeof(hf_driver_name), "%s", dev_info.driver_name);
    }
    hf_port_id = port_id;
    hf_mtu = actual_mtu;
    hf_rx_desc = rx_desc;
    hf_tx_desc = tx_desc;
    hf_rx_queues = 1;
    hf_tx_queues = 1;
    hf_frame_capacity = (uint16_t)frame_capacity;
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
        uint32_t pkt_len = rte_pktmbuf_pkt_len(bufs[i]);
        uint16_t wire_len = pkt_len > UINT16_MAX ? UINT16_MAX : (uint16_t)pkt_len;
        uint16_t copy_len = wire_len;
        frames[i].flags = 0;
        if (wire_len > hf_frame_capacity) {
            frames[i].flags = HF_DPDK_FRAME_FLAG_TRUNCATED;
        }
        if (copy_len > HF_DPDK_FRAME_CAPACITY) {
            copy_len = HF_DPDK_FRAME_CAPACITY;
            frames[i].flags = HF_DPDK_FRAME_FLAG_TRUNCATED;
        }
        frames[i].len = wire_len;
        if (copy_len != 0) {
            const void *src = rte_pktmbuf_read(bufs[i], 0, copy_len, frames[i].data);
            if (src == NULL) {
                frames[i].flags = HF_DPDK_FRAME_FLAG_TRUNCATED;
            } else if (src != frames[i].data) {
                memcpy(frames[i].data, src, copy_len);
            }
        }
        rte_pktmbuf_free(bufs[i]);
    }
    return n;
}

uint16_t hf_dpdk_rx_burst_refs(
    hf_dpdk_rx_burst_refs_cb callback,
    void *ctx,
    uint16_t max_frames) {
    if (!hf_initialized || max_frames == 0) {
        if (callback != NULL) {
            callback(NULL, 0, ctx);
        }
        return 0;
    }

    struct rte_mbuf *bufs[HF_DPDK_BURST];
    struct hf_dpdk_frame_ref refs[HF_DPDK_BURST];
    uint16_t limit = max_frames < HF_DPDK_BURST ? max_frames : HF_DPDK_BURST;
    uint16_t n = rte_eth_rx_burst(hf_port_id, 0, bufs, limit);
    for (uint16_t i = 0; i < n; i++) {
        uint32_t pkt_len = rte_pktmbuf_pkt_len(bufs[i]);
        uint16_t wire_len = pkt_len > UINT16_MAX ? UINT16_MAX : (uint16_t)pkt_len;
        refs[i].data = NULL;
        refs[i].len = wire_len;
        refs[i].flags = 0;

        if (pkt_len > UINT16_MAX || wire_len > hf_frame_capacity) {
            refs[i].flags = HF_DPDK_FRAME_FLAG_TRUNCATED;
            continue;
        }

        if (rte_pktmbuf_data_len(bufs[i]) < wire_len) {
            const void *src = rte_pktmbuf_read(bufs[i], 0, wire_len, hf_rx_ref_scratch[i]);
            if (src == NULL) {
                refs[i].flags = HF_DPDK_FRAME_FLAG_TRUNCATED;
                continue;
            }
            if (src != hf_rx_ref_scratch[i]) {
                memcpy(hf_rx_ref_scratch[i], src, wire_len);
            }
            refs[i].data = hf_rx_ref_scratch[i];
            refs[i].flags = HF_DPDK_FRAME_FLAG_SCRATCH_COPIED;
            continue;
        }

        refs[i].data = rte_pktmbuf_mtod(bufs[i], const uint8_t *);
    }

    if (callback != NULL) {
        callback(refs, n, ctx);
    }

    for (uint16_t i = 0; i < n; i++) {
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
        if (len > hf_frame_capacity || len > HF_DPDK_FRAME_CAPACITY) {
            break;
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

int hf_dpdk_get_port_info(struct hf_dpdk_port_info *info) {
    if (!hf_initialized || info == NULL) {
        return -1;
    }
    memset(info, 0, sizeof(*info));
    info->port_id = hf_port_id;
    info->mtu = hf_mtu;
    info->rx_desc = hf_rx_desc;
    info->tx_desc = hf_tx_desc;
    info->rx_queues = hf_rx_queues;
    info->tx_queues = hf_tx_queues;
    memcpy(info->mac, hf_mac, sizeof(info->mac));
    snprintf(info->driver_name, sizeof(info->driver_name), "%s", hf_driver_name);
    return 0;
}

int hf_dpdk_get_eth_stats(struct hf_dpdk_eth_stats *out) {
    if (!hf_initialized || out == NULL) {
        return -EINVAL;
    }

    struct rte_eth_stats stats;
    memset(&stats, 0, sizeof(stats));
    int ret = rte_eth_stats_get(hf_port_id, &stats);
    if (ret < 0) {
        return ret;
    }

    out->rx_packets = stats.ipackets;
    out->tx_packets = stats.opackets;
    out->rx_bytes = stats.ibytes;
    out->tx_bytes = stats.obytes;
    out->rx_missed = stats.imissed;
    out->rx_errors = stats.ierrors;
    out->tx_errors = stats.oerrors;
    out->rx_nombuf = stats.rx_nombuf;
    return 0;
}

void hf_dpdk_shutdown(void) {
    if (!hf_initialized) {
        return;
    }
    rte_eth_dev_stop(hf_port_id);
    rte_eth_dev_close(hf_port_id);
    if (hf_pool != NULL) {
        rte_mempool_free(hf_pool);
    }
    rte_eal_cleanup();
    hf_dpdk_reset_state();
}
