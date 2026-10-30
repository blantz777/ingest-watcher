#!/bin/bash

./gradlew bootJar
#scp -r scripts/* mini3:~/ingest/scripts
#ssh mini3 chmod -R 755 ~/ingest/scripts/*.sh 
#scp scripts/crontab.txt mini3:~/ingest/scripts
#ssh mini3 "crontab ~/ingest/scripts/crontab.txt"
scp build/libs/ingest*SNAPSHOT.jar mini3:~/ingest/lib
echo
echo "Killing old process"
ssh mini3 killall -KILL java
# NOTE: this only copies the jar. The running JVM keeps serving from the old (now overwritten) jar
# until it is restarted, which corrupts class loading -- restart the service after deploying.
#echo "Jar copied. Restart the service on mini3 (the running process is still using the old jar)."
