#!/usr/bin/env sh
# Source this script to configure llama.cpp ggml-rpc over usb4-rdma:
#   . adapters/llama-rpc/env.sh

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
    if [ -n "$_u4_dir" ] && [ -e "$_u4_dir/libusb4_rpc.so" ]; then
        _u4_found=1
        break
    fi
done
IFS=$_u4_old_ifs

if [ "$_u4_found" -ne 1 ]; then
    echo "error: libusb4_rpc.so not found on LD_LIBRARY_PATH (set U4RD_LIB)" >&2
    return 1 2>/dev/null || exit 1
fi

export GGML_RPC_USB4=1
export USB4_RPC_PIPELINE_SEND="${USB4_RPC_PIPELINE_SEND:-1}"

unset _u4_found _u4_old_ifs _u4_dir
