FROM denoland/deno:2.9.9
WORKDIR /app
COPY packages.txt build.ts run.ts ./
RUN deno run -A build.ts && deno cache run.ts && chown -R 1500:1500 /packages /deno-dir /app
USER 1500
