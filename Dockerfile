FROM ubuntu:latest
LABEL authors="wrestler"

ENTRYPOINT ["top", "-b"]