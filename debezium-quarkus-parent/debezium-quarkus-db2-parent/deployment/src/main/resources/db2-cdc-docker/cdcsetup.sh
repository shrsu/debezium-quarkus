#!/bin/bash

if [ ! -f /asncdctools/src/asncdc.nlk ]; then
rc=1
echo "Waiting for $DB2INSTANCE to exist ..."
while [ "$rc" -ne 0 ]
do
   sleep 5
   id $DB2INSTANCE
   rc=$?
   echo '.'
done

su  -c "/asncdctools/src/dbsetup.sh $DBNAME"   - $DB2INSTANCE
fi
touch /asncdctools/src/asncdc.nlk

# Wait for CDC infrastructure to be ready
sleep 10

# Start capture agent via HOME-relative path so that ASNCDCSERVICES pgrep pattern matches
su - $DB2INSTANCE -s /bin/bash -c "nohup ~/sqllib/bin/asncap capture_schema=asncdc capture_server=$DBNAME > /tmp/asncap.log 2>&1 &"

# Report success only when ASNCDC.ADDTABLE is installed and asncap answers a status command
result="failed: ASNCDC.ADDTABLE is missing or asncap does not answer, see /tmp/asncap.log"
for attempt in $(seq 1 24); do
   if su - $DB2INSTANCE -c "db2 connect to $DBNAME > /dev/null && db2 -x \"SELECT ROUTINENAME FROM SYSCAT.ROUTINES WHERE ROUTINESCHEMA = 'ASNCDC' AND ROUTINENAME = 'ADDTABLE'\" | grep -q ADDTABLE && db2 -x \"VALUES ASNCDC.ASNCDCSERVICES('start', 'asncdc')\" > /dev/null && db2 -x \"VALUES ASNCDC.ASNCDCSERVICES('status', 'asncdc')\" | grep -q ASN0520I"; then
      result="completed successfully"
      break
   fi
   sleep 5
done
echo "CDC setup $result"
