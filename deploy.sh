#!/bin/bash

./gradlew bootJar
scp -r scripts/* mini1:/home/brian/ingest/scripts
ssh mini1 chmod 755 /home/brian/ingest/scripts/*.sh /home/brian/ingest/scripts/feeds/*.sh
scp build/libs/ingest*.jar mini1:/home/brian/ingest/lib

