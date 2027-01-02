FROM mcr.microsoft.com/playwright:v1.66.0-noble@sha256:34fd38488e4367bb217f88795119f8f07eb2822ee8684d7f24d3430945319bbe
WORKDIR /bench
COPY package*.json ./
RUN npm ci --ignore-scripts --no-fund --no-audit
COPY *.mjs ./
USER pwuser
ENTRYPOINT ["node", "graph.mjs"]
