ARG TARGETARCH

FROM scratch AS snuffle-amd64
ADD --checksum=sha256:158e6244b31d3518d7d3315c97b239d749e38444566c8164178f8f8cf56b9c2b --chmod=0555 https://github.com/PostHog/snuffle/releases/download/v0.136.0/snuffle-linux-amd64 /snuffle

FROM scratch AS snuffle-arm64
ADD --checksum=sha256:d5d920169e9fe133105c9992e5bd351ded1b5b6c9077b2abab515b217238880a --chmod=0555 https://github.com/PostHog/snuffle/releases/download/v0.136.0/snuffle-linux-arm64 /snuffle

FROM snuffle-${TARGETARCH}
ADD --checksum=sha256:43070e2d4e532684de521b885f385d0841030efa2b1a20bafb76133a5e1379c1 --chmod=0444 https://raw.githubusercontent.com/PostHog/snuffle/b736a902bce6da6cad75cc8685738d3e5d2799f6/LICENSE /LICENSE
USER 65532:65532
ENTRYPOINT ["/snuffle"]
