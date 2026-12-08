FROM ghcr.io/home-assistant/base:3.24
RUN apk add --no-cache python3 py3-paho-mqtt
COPY app.py index.html /app/
COPY run.sh /run.sh
RUN chmod a+x /run.sh
CMD ["/run.sh"]
