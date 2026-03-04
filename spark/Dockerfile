FROM spark:3.5.7-python3

USER root
RUN mkdir -p /opt/spark/jars
ADD https://jdbc.postgresql.org/download/postgresql-42.7.3.jar /opt/spark/jars/postgresql.jar
RUN chmod 644 /opt/spark/jars/postgresql.jar

