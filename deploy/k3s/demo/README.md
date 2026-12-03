# k3s Gateway 복구 시험

실제 복구 시험 실행 코드와 실행기를 검증하는 단위 테스트를 함께 관리한다. 두 파일은 서로 다른 AWS 시험 결과가 아니다.

| 구분 | 파일 | 확인하는 내용 | 실행 환경 |
|---|---|---|---|
| 실제 파드 복구 시험 실행기 | [k3s_recovery_demo.py](k3s_recovery_demo.py) | 요청 부하 중 gateway 파드 1개 정상 종료, 생존 파드의 요청 처리 및 교체 파드 Ready·요청 처리 확인 | AWS k3s 내부 Job |
| 실행기 단위 테스트 | [k3s_recovery_demo_test.py](k3s_recovery_demo_test.py) | 모의 Kubernetes API와 로컬 HTTP 서버로 성공·실패 판정, 요청 분산 확인, 오류 집계를 검증 | 로컬 Python, AWS 접속 불필요 |

단위 테스트는 실제 AWS 파드를 종료하지 않는다. 교체 파드가 없는데도 복구 성공으로 판정하는 오류 등을 검사하며 실제 AWS 시험을 대신하지 않는다.

## 실행

저장소 루트에서 실행한다. 단위 테스트는 Python 표준 라이브러리만 사용한다.

```bash
python deploy/k3s/demo/k3s_recovery_demo_test.py
```

실제 AWS 시험은 사전 준비를 마친 뒤 앱 서버에서 실행한다. 실제 gateway 파드 1개를 정상 종료하고 테스트 거래를 남긴다.

```bash
bash deploy/k3s/demo/run.sh
```

설치·실행·정리 절차는 [OPERATIONS.md](OPERATIONS.md)에 있다. 시험 범위는 gateway HTTP 응답과 교체 파드 준비까지다. 파드 2개 동시 중단·노드 장애·DB 복원은 검증하지 않는다.

## 실제 시험 결과와 증빙

[2026-11-29 AWS 시험 기록](../../../docs/tests/k3s_recovery/20261129_recovery/README.md)에 결과 JSON과 Grafana 캡처가 있다. 요청 893건, 실패 0건, 복구 8.05초는 이 실제 실행의 결과다.
