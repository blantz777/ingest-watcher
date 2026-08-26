#!/bin/bash

./gradlew bootJar
#scp -r scripts/* mini3:~/ingest/scripts
#ssh mini3 chmod -R 755 ~/ingest/scripts/*.sh 
#scp scripts/crontab.txt mini3:~/ingest/scripts
#ssh mini3 "crontab ~/ingest/scripts/crontab.txt"
scp build/libs/ingest*SNAPSHOT.jar mini3:~/ingest/lib
echo
echo "Now go to mini3 and kill the Java process for this to take effect"

