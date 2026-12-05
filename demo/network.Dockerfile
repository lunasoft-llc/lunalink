# Toxiproxy plus a script that cuts and restores the TCP links between the nodes and the master.
FROM ghcr.io/shopify/toxiproxy:2.12.0 AS toxiproxy

FROM alpine:3.22
COPY --from=toxiproxy /toxiproxy /usr/local/bin/toxiproxy
COPY --from=toxiproxy /toxiproxy-cli /usr/local/bin/toxiproxy-cli
COPY network.sh /usr/local/bin/network.sh
RUN chmod +x /usr/local/bin/network.sh
ENTRYPOINT ["/usr/local/bin/network.sh"]
