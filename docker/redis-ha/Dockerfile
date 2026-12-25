FROM redis:7.2-alpine

RUN apk add --no-cache su-exec

COPY --chmod=0755 docker/redis-ha/redis-node.sh /usr/local/bin/posthog-redis-node
COPY --chmod=0755 docker/redis-ha/redis-sentinel.sh /usr/local/bin/posthog-redis-sentinel
