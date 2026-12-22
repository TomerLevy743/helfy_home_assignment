FROM node:22-alpine

WORKDIR /app
COPY package*.json ./
RUN npm install --omit=dev
COPY index.js ./

ENV KAFKA_BROKERS=broker:29092
ENV KAFKA_TOPIC=newdb_users
ENV METRICS_PORT=9464
EXPOSE 9464

CMD ["node", "index.js"]
