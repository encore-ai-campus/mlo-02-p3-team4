#!/usr/bin/env bash
# 게이트웨이 롤링 재시작 중 요청 실패 확인
# - 목적: kubectl rollout restart deployment/gateway 동안 요청이 끊기지 않는지 확인 (목표: 실패 0건)
# - 입력: 인자 1 확인 주소(기본: 게이트웨이 Service의 /ready), 인자 2 시간(초, 기본 30), 인자 3 초당 요청 수(기본 10)
# - 출력: 성공·실패 건수와 가용률
# - 하지 않는 것: 파드 강제 종료, 노드 장애 (파드 1개 정상 종료 시험은 deploy/k3s/demo/k3s_recovery_demo.py)
# 실행: bash deploy/k3s/rolling_restart_test.sh
set -euo pipefail

TARGET_URL="${1:-}"
DURATION_SEC="${2:-30}"
REQ_PER_SEC="${3:-10}"
NAMESPACE="${NAMESPACE:-aegis}"
DEPLOYMENT="${DEPLOYMENT:-gateway}"

# kubectl 또는 k3s kubectl 찾기
if command -v kubectl >/dev/null 2>&1; then
  K8S="kubectl"
elif command -v k3s >/dev/null 2>&1; then
  K8S="sudo k3s kubectl"
else
  echo "Error: Neither kubectl nor k3s found." >&2
  exit 1
fi

if [ -z "${TARGET_URL}" ]; then
  if ! GW_IP=$(${K8S} -n "${NAMESPACE}" get svc gateway -o jsonpath='{.spec.clusterIP}'); then
    echo "Error: Failed to find gateway Service ClusterIP." >&2
    exit 1
  fi
  if [ -z "${GW_IP}" ] || [ "${GW_IP}" = "None" ]; then
    echo "Error: Gateway Service ClusterIP is unavailable." >&2
    exit 1
  fi
  TARGET_URL="http://${GW_IP}:8000/ready"
fi

echo "===================================================================="
echo " Starting Zero-Downtime Rolling Restart Test"
echo " Target URL   : ${TARGET_URL}"
echo " Duration     : ${DURATION_SEC}s"
echo " Target Rate  : ${REQ_PER_SEC} req/s"
echo " Deployment   : ${NAMESPACE}/${DEPLOYMENT}"
echo " K8s Command  : ${K8S}"
echo "===================================================================="

TOTAL_REQ=0
SUCCESS_REQ=0
FAILED_REQ=0
TMP_RES=$(mktemp)

# 백그라운드 요청 반복
send_requests() {
  local end_time=$((SECONDS + DURATION_SEC))
  local delay
  delay=$(awk "BEGIN {print 1.0 / ${REQ_PER_SEC}}")

  while [ $SECONDS -lt $end_time ]; do
    status=$(curl -s -o /dev/null -w "%{http_code}" --connect-timeout 2 --max-time 3 "${TARGET_URL}" || echo "000")
    echo "${status}" >> "${TMP_RES}"
    sleep "${delay}"
  done
}

# 백그라운드에서 요청 보내기 시작
send_requests &
SENDER_PID=$!
echo "Traffic generator started (PID: ${SENDER_PID})"

# 기준 트래픽이 잡히도록 3초 기다림
sleep 3

echo "Triggering rolling restart..."
${K8S} rollout restart deployment/"${DEPLOYMENT}" -n "${NAMESPACE}"

echo "Waiting for rollout to finish..."
${K8S} rollout status deployment/"${DEPLOYMENT}" -n "${NAMESPACE}" --timeout=60s

echo "Rollout completed. Waiting for traffic generation to conclude..."
wait "${SENDER_PID}" || true

# 결과 집계
TOTAL_REQ=$(wc -l < "${TMP_RES}")
SUCCESS_REQ=$(grep -c "^200$" "${TMP_RES}" || true)
FAILED_REQ=$((TOTAL_REQ - SUCCESS_REQ))

echo "===================================================================="
echo " Test Results"
echo " Total Requests  : ${TOTAL_REQ}"
echo " Successful (OK) : ${SUCCESS_REQ}"
echo " Failed (non-200): ${FAILED_REQ}"
echo " Response code counts:"
sort "${TMP_RES}" | uniq -c
rm -f "${TMP_RES}"
echo "===================================================================="

if [ "${FAILED_REQ}" -eq 0 ] && [ "${TOTAL_REQ}" -gt 0 ]; then
  echo ">>> SUCCESS: Zero-downtime rolling restart verified! 0 failed requests."
  exit 0
else
  echo ">>> FAILURE: ${FAILED_REQ} requests failed during deployment."
  exit 1
fi
