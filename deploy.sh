#!/bin/bash

./gradlew bootJar
scp scripts/* mini1:~/ingest/scripts
scp build/libs/ingest*.jar mini1:~/ingest/lib

