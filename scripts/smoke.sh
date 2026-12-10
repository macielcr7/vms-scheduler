#!/usr/bin/env bash
set -euo pipefail

root_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
random_hex() { od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]'; }

# A new project and volumes are created for every run. No host media path is touched.
project="vms-scheduler-smoke-$(random_hex)"
env_file="$(mktemp)"
compose_file="$root_dir/tests/smoke/compose.yaml"
docker_env_file="$env_file"
if command -v cygpath >/dev/null 2>&1; then
  # Git Bash must not rewrite container paths passed to the Windows Docker CLI.
  compose_file="$(cygpath -w "$compose_file")"
  docker_env_file="$(cygpath -w "$env_file")"
  export MSYS_NO_PATHCONV=1
fi
export SMOKE_ROOT_PASSWORD="$(random_hex)"
export SMOKE_DATABASE_PASSWORD="$(random_hex)"
export SMOKE_RABBIT_PASSWORD="$(random_hex)"
fixture_password="$(random_hex)"
reconcile_source='smoke/reconcile.dav'
reconcile_target='smoke/reconcile.mp4'
cleanup_source='smoke/expired.dav'
cleanup_target='smoke/expired.mp4'

compose() {
  docker compose --project-name "$project" --env-file "$docker_env_file" -f "$compose_file" "$@"
}
cleanup() {
  local rc=$?
  trap - EXIT
  if [[ $rc -ne 0 ]]; then
    compose logs --tail=150 scheduler database engine-stub migrate rabbitmq mysql || true
  fi
  compose down --volumes --remove-orphans --rmi local >/dev/null 2>&1 || true
  rm -f "$env_file"
  exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mysql_exec() {
  compose exec -T -e "MYSQL_PWD=$SMOKE_DATABASE_PASSWORD" mysql \
    mysql --protocol=TCP --host=127.0.0.1 --user=scheduler_smoke \
    --database=scheduler_smoke --batch --skip-column-names --execute "$1"
}
wait_until() {
  local label="$1"
  shift
  for ((attempt=0; attempt<90; attempt++)); do
    if "$@"; then return 0; fi
    sleep 1
  done
  echo "Timed out waiting for $label" >&2
  return 1
}

echo "Starting isolated Database, MySQL, RabbitMQ and Engine stub ($project)"
compose up --detach --build database rabbitmq engine-stub

# The media volume is disposable and owned by the non-root application user.
compose exec -T mysql sh -c '
  printf "reconcile fixture" > /data/media/smoke/reconcile.dav
  printf "expired original" > /data/media/smoke/expired.dav
  printf "expired conversion" > /data/media/smoke/expired.mp4
  chown -R 65532:65532 /data/media/smoke
'

echo "Creating a live schedule and reconciliation/retention fixtures"
ids="$(mysql_exec "
  INSERT INTO dvrs (name, ip_address, port, username, password, manufacturer, status, max_channels)
  VALUES ('smoke-dvr', '192.0.2.1', 37777, 'unused', '${fixture_password}', 'dahua', 'active', 10);
  SET @dvr = LAST_INSERT_ID();
  INSERT INTO cameras (dvr_id, channel, name, status, recording_enabled, streaming_enabled, continuous_stream_enabled)
  VALUES (@dvr, 1, 'smoke-camera', 'active', TRUE, TRUE, FALSE);
  SET @camera = LAST_INSERT_ID();
  SET @start = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 10 SECOND);
  SET @end = DATE_ADD(@start, INTERVAL 5 MINUTE);
  INSERT INTO recording_schedules (dvr_id, camera_id, schedule_name, enabled, start_time, end_time, days_of_week, status, next_run_time)
  VALUES (@dvr, @camera, 'smoke-due', TRUE, TIME(@start), TIME(@end), JSON_ARRAY(WEEKDAY(@start) + 1), 'active', @start);
  SET @schedule = LAST_INSERT_ID();
  SET @now = UTC_TIMESTAMP();
  INSERT INTO recordings (dvr_id, camera_id, file_name, file_path, file_size, duration, start_time, end_time, recording_type, status, conversion_status)
  VALUES (@dvr, @camera, 'reconcile.dav', '${reconcile_source}', 17, 5, DATE_SUB(@now, INTERVAL 2 MINUTE), DATE_SUB(@now, INTERVAL 115 SECOND), 'manual', 'completed', 'pending');
  SET @reconcile = LAST_INSERT_ID();
  SET @old = DATE_SUB(@now, INTERVAL 5 DAY);
  INSERT INTO recordings (dvr_id, camera_id, file_name, file_path, file_size, duration, start_time, end_time, recording_type, status, conversion_status, mp4_file_name, mp4_file_path, mp4_file_size, mp4_duration_seconds, original_deleted, created_at, updated_at)
  VALUES (@dvr, @camera, 'expired.dav', '${cleanup_source}', 16, 5, DATE_SUB(@old, INTERVAL 10 SECOND), DATE_SUB(@old, INTERVAL 5 SECOND), 'manual', 'completed', 'completed', 'expired.mp4', '${cleanup_target}', 18, 5, FALSE, @old, @old);
  SET @expired = LAST_INSERT_ID();
  INSERT INTO system_config (\`key\`, value, description, category) VALUES
    ('recording.retention_days', '1', 'Smoke retention', 'recording'),
    ('recording.auto_cleanup', 'true', 'Smoke cleanup', 'recording'),
    ('media.auto_conversion_enabled', 'true', 'Smoke conversion', 'media')
  ON DUPLICATE KEY UPDATE value = VALUES(value);
  SELECT CONCAT_WS('|', @dvr, @camera, @schedule, @reconcile, @expired);
")"
IFS='|' read -r dvr_id camera_id schedule_id reconcile_id expired_id <<< "$ids"
for id in "$dvr_id" "$camera_id" "$schedule_id" "$reconcile_id" "$expired_id"; do
  [[ "$id" =~ ^[0-9]+$ && "$id" != 0 ]] || { echo "Invalid fixture IDs" >&2; exit 1; }
done

echo "Starting Scheduler and waiting for readiness"
compose up --detach --build scheduler
compose exec -T engine-stub /smoke-engine wait-ready

recording_started() {
  local request recording_id request_dvr request_camera channel duration request_file sql_result
  request="$(compose exec -T mysql cat /data/media/smoke/engine-request 2>/dev/null)" || return 1
  IFS='|' read -r recording_id request_dvr request_camera channel duration request_file <<< "$request"
  [[ "$recording_id" =~ ^[0-9]+$ && "$request_dvr" == "$dvr_id" && "$request_camera" == "$camera_id" && "$channel" == 1 && "$duration" =~ ^[0-9]+$ && "$duration" -gt 0 && -n "$request_file" ]] || return 1
  sql_result="$(mysql_exec "SELECT COUNT(*) FROM recordings r JOIN recording_schedules s ON s.id = r.schedule_id WHERE r.id = ${recording_id} AND r.schedule_id = ${schedule_id} AND r.status = 'processing' AND r.recording_type = 'scheduled' AND s.last_run_time IS NOT NULL AND s.next_run_time > UTC_TIMESTAMP();")" || return 1
  [[ "$sql_result" == 1 ]] || return 1
  [[ "$(mysql_exec "SELECT file_path FROM recordings WHERE id = ${recording_id};")" == "$request_file" ]]
}
conversion_queued() {
  [[ "$(mysql_exec "SELECT conversion_status FROM recordings WHERE id = ${reconcile_id};")" == queued ]]
}
retention_done() {
  [[ "$(mysql_exec "SELECT COUNT(*) FROM recordings WHERE id = ${expired_id};")" == 0 ]] || return 1
  compose exec -T mysql sh -c 'test ! -e /data/media/smoke/expired.dav && test ! -e /data/media/smoke/expired.mp4'
}

wait_until 'scheduled recording and Engine request' recording_started
echo "Scheduled recording and Engine request verified"
compose exec -T engine-stub /smoke-engine check-conversion "$reconcile_id" "$reconcile_source" "$reconcile_target"
wait_until 'conversion marked queued' conversion_queued
echo "Conversion reconciliation and RabbitMQ message verified"
wait_until 'expired media and database row deletion' retention_done
echo "Retention cleanup verified"
echo "Scheduler smoke passed"
