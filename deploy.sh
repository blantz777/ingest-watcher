#!/bin/bash

./gradlew bootJar
#scp -r scripts/* mini3:/Users/brian/ingest/scripts
#ssh mini3 chmod 755 /Users/brian/ingest/scripts/*.sh /Users/brian/ingest/scripts/feeds/*.sh
scp build/libs/ingest*.jar mini3:/Users/brian/ingest/lib

