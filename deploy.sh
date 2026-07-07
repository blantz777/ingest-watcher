#!/bin/bash

#./gradlew bootJar
scp -r scripts/* mini3:/home/brian/ingest/scripts
#ssh mini3 chmod 755 /home/brian/ingest/scripts/*.sh /home/brian/ingest/scripts/feeds/*.sh
#scp build/libs/ingest*.jar mini3:/home/brian/ingest/lib

