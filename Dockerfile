FROM scratch

WORKDIR /service

COPY dist/transactional-outbox /transactional-outbox
COPY src/migrations /service/migrations

ENV APP_PORT=8093
ENV DATABASE_PATH=/service/data/outbox.sqlite
ENV MIGRATIONS_PATH=/service/migrations

EXPOSE 8093

ENTRYPOINT ["/transactional-outbox"]
