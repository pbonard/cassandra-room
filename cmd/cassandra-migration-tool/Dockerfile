# cassandra-migration-tool image: the cassandra-migration-tool binary on a minimal base.
# Flags go after the image name; logins come from the SRC_/DST_CASSANDRA_USERNAME/PASSWORD environment variables,
# and the CA files for -src-ca and -dst-ca have to be mounted.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/cassandra-migration-tool ./cmd/cassandra-migration-tool

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/cassandra-migration-tool /usr/local/bin/cassandra-migration-tool
# numeric, so Kubernetes can check runAsNonRoot (the base image names the user nonroot)
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/cassandra-migration-tool"]
