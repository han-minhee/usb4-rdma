#!/usr/bin/env sh
# Source this script to configure ROCm/CUDA RCCL/NCCL for vLLM over usb4-rdma:
#   . adapters/vllm/env.sh

USB4_BACKEND="${USB4_BACKEND:-rocm}"
case "$USB4_BACKEND" in
    rocm) _u4_plugin_lib="librccl-net-usb4.so" ;;
    cuda) _u4_plugin_lib="libnccl-net-usb4.so" ;;
    *)
        echo "error: unsupported USB4_BACKEND='$USB4_BACKEND' (expected rocm or cuda)" >&2
        return 2 2>/dev/null || exit 2
        ;;
esac

if [ -n "${U4RD_LIB:-}" ]; then
    export LD_LIBRARY_PATH="${U4RD_LIB}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
fi

if [ -z "${USB4_RDMA_SOCKET:-}" ]; then
    echo "error: USB4_RDMA_SOCKET is not set" >&2
    return 1 2>/dev/null || exit 1
fi
if [ ! -S "$USB4_RDMA_SOCKET" ]; then
    echo "error: USB4_RDMA_SOCKET '$USB4_RDMA_SOCKET' is not an active Unix socket" >&2
    return 1 2>/dev/null || exit 1
fi

_u4_found=0
_u4_old_ifs=$IFS
IFS=:
for _u4_dir in ${LD_LIBRARY_PATH:-}; do
    if [ -n "$_u4_dir" ] && [ -e "$_u4_dir/$_u4_plugin_lib" ]; then
        _u4_found=1
        break
    fi
done
IFS=$_u4_old_ifs

if [ "$_u4_found" -ne 1 ]; then
    echo "error: $_u4_plugin_lib not found on LD_LIBRARY_PATH (set U4RD_LIB or copy libusb4_net.so -> $_u4_plugin_lib)" >&2
    return 1 2>/dev/null || exit 1
fi

export NCCL_NET="Usb4Rdma"
export NCCL_NET_PLUGIN="usb4"
export NCCL_NET_GDR_LEVEL="LOC"
export NCCL_BUFFSIZE="16777216"
export NCCL_MIN_NCHANNELS="4"
export USB4_RDMA_SPEED_MBPS="${USB4_RDMA_SPEED_MBPS:-80000}"

if [ -n "${VLLM_HOST_IP:-}" ]; then
    export VLLM_HOST_IP
fi
if [ -n "${GLOO_SOCKET_IFNAME:-}" ]; then
    export GLOO_SOCKET_IFNAME
    export NCCL_SOCKET_IFNAME="${NCCL_SOCKET_IFNAME:-$GLOO_SOCKET_IFNAME}"
fi

unset _u4_plugin_lib _u4_found _u4_old_ifs _u4_dir
