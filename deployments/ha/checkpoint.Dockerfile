ARG ETCD_IMAGE=quay.io/coreos/etcd:v3.7.1@sha256:3c66a5191d37a11af19f50ad49beed162a988bd1752eabc9fe6b164f7ee443e5
FROM ${ETCD_IMAGE} AS etcd

FROM alpine:3.23.3@sha256:25109184c71bdad752c8312a8623239686a9a2071e8825f20acb8f2198c3f659
COPY --from=etcd /usr/local/bin/etcdctl /usr/local/bin/etcdutl /usr/local/bin/
COPY tools/checkpoint.sh /usr/local/bin/checkpoint
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/checkpoint"]
