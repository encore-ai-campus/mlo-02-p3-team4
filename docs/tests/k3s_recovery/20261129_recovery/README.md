# k3s 무중단(파드 장애 복구) 시험 (2026-11-29, AWS k3s 2노드)

gateway를 파드 2개(`replicas: 2`)로 띄운 상태에서 90초 동안 초당 10건씩 요청을 보내고, 15초 시점에 파드 1개를 정상 종료했다. Deployment가 새 파드를 띄우는 동안 남은 파드가 요청을 받는지 확인했다. 자동 확장(HPA)이 아니라 고정 2개 중 1개가 죽었을 때의 복구 시험이다.

| 파일 | 내용 |
|---|---|
| [recovery_demo_20261129.json](recovery_demo_20261129.json) | 시험 결과 원본 (run_id 115d79ab77fd) |
| [recovery_json_summary.png](recovery_json_summary.png) | 결과 요약: 요청 893건 모두 승인, 실패 0건, 복구 8.05초, p95 10.8 ms |
| [recovery_injected_fault.png](recovery_injected_fault.png) | Grafana: 장애 주입 시점 |
| [recovery_http_failures.png](recovery_http_failures.png) | Grafana: 누적 요청 실패 0건 |
| [recovery_requests_by_result.png](recovery_requests_by_result.png) | Grafana: 결과별 초당 요청 수 |
| [recovery_ready_time.png](recovery_ready_time.png) | Grafana: 교체 파드 Ready까지 약 8초 |

- 실행 스크립트: [`deploy/k3s/demo/k3s_recovery_demo.py`](../../../../deploy/k3s/demo/k3s_recovery_demo.py), 그 단위 테스트: [`deploy/k3s/demo/k3s_recovery_demo_test.py`](../../../../deploy/k3s/demo/k3s_recovery_demo_test.py), 배포 파일: [`deploy/k3s/demo/`](../../../../deploy/k3s/demo/)
- 범위: gateway HTTP 응답과 교체 파드 준비까지. 강제 종료·노드 장애·DB 정합성은 포함하지 않았다.


## 실행 코드와 단위 테스트의 차이

- **실제 복구 시험**: AWS k3s에서 요청 부하 중 gateway 파드 1개를 정상 종료하고 교체 파드가 준비될 때까지 확인했다. 이 폴더의 JSON과 Grafana 캡처가 그 결과다.
- **실행기 단위 테스트**: 모의 Kubernetes API와 로컬 HTTP 서버로 시험 프로그램의 성공·실패 판정을 확인한다. AWS 파드를 종료하지 않으며 별도의 AWS 복구 시험 결과가 아니다.

두 코드는 [`deploy/k3s/demo/`](../../../../deploy/k3s/demo/README.md)에 함께 있다. 실행 방법과 파일별 역할은 해당 폴더 README에서 확인한다.
