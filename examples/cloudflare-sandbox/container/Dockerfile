# The sandbox: Python for programs, a shell for commands. No network but the harness's bridge.
FROM python:3.12-alpine
RUN apk add --no-cache tini util-linux
WORKDIR /workspace
# An init, so ended commands do not stay as zombies.
ENTRYPOINT ["tini", "--"]
CMD ["sleep", "infinity"]
