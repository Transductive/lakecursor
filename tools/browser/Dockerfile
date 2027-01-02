FROM mcr.microsoft.com/playwright:v1.66.0-noble@sha256:34fd38488e4367bb217f88795119f8f07eb2822ee8684d7f24d3430945319bbe
# Use only the pinned headless shell. The runner controls network recording.
RUN ln -s /ms-playwright/chromium_headless_shell-*/chrome-headless-shell-linux64/chrome-headless-shell /usr/local/bin/lakecursor-chromium && test -x /usr/local/bin/lakecursor-chromium
WORKDIR /bench
COPY package*.json ./
RUN npm ci --ignore-scripts --no-fund --no-audit
COPY *.mjs ./
USER pwuser
ENTRYPOINT ["node", "graph.mjs"]
