#!/usr/bin/env bash
set -euo pipefail

sample_id="$(date +%s)-$$"
email="cdc-sample-${sample_id}@example.com"
username="cdc_sample_${sample_id}"

docker exec -i -e MYSQL_PWD=password mysql-container mysql --user=user myProject <<SQL
INSERT INTO users (email, username, password)
VALUES ('${email}', '${username}', 'sample-password');

UPDATE users
SET username = '${username}_updated'
WHERE email = '${email}';

DELETE FROM users
WHERE email = '${email}';
SQL

printf 'Sent insert, update, and delete CDC test events for %s\n' "$email"
