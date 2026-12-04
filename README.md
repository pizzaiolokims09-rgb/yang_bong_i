# 양봉이 운영 코드

이 폴더는 기존 GitHub `yang_bong_i` main(3a8d267) 기반의 실계좌 운영 복원 소스다. 비밀 설정과 실제 거래 데이터는 포함하지 않는다.

- 서버 폴더: `/home/ubuntu/trading-bots/yangbong-live`
- 운영 서비스: `yangbong.service`, 실행기 `runtime_run.py`
- 평일 15:00:20 KST에 AI 판단 후 필요한 경우 리밸런싱. 휴장/장외에는 주문 차단.
- 자동매매/패닉 상태는 `state.json`에 보관하며 재시작으로 사용자의 패닉을 해제하지 않는다.
- Telegram `/status`로 조회하고 `/panic`으로 중지한다.
- broker 경계: `rebalance_runtime.py` → `trader.broker` adapter → KIS API. SQLite 의도/체결 기록은 `data/confirmed_execution/orders.db`에 있다.
- 로그: `logs/yangbong.log`, 예약/판단/불확실 주문은 실패를 숨기지 않고 기록한다.
- 기본 권한은 차단이다. 실계좌 주문은 승인된 서비스의 두 운영 플래그와 자동매매/패닉/달력/자금/주문 대사를 모두 통과해야 한다.

기존 전체 계좌 취소, 결과가 불확실한 주문 재전송, 예상 매도대금 중복 합산, 시드 자동 증액, 미등록 자산 전량 청산은 제거했다. 추가 TLH 매도·재매수와 정의되지 않았던 legacy TWAP 경로는 중단했고 목표 비중 주문을 체결 확인하며 순차 집행한다. 거래 구조를 단순화한 초기 복원 버전이며 기존의 모든 보조 매매 기능을 그대로 켠 버전은 아니다.

`.env`에 기존 KIS·Telegram·Gemini 설정이 필요하다. 실계좌 운영 전 계좌/시드/보호금/관리 자산을 검토해야 하며 키 값을 로그나 Git에 넣지 않는다. 직접 실행할 때 운영 플래그가 없으면 차단 모드다. 서버 서비스 파일에는 비밀값이 없다.

회귀는 `verify_rebalance.py`와 `tests/`의 KIS governor/실행 테스트로 구성한다. 테스트는 외부 네트워크를 차단하고 가짜 주문을 쓴다. 실제 체결 성공을 이 테스트의 성공으로 대신하지 않는다.
