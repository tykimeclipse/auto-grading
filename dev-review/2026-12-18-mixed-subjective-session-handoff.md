# 혼합 시험지 운영 배포 인수인계

2026-12-18 · 작업 폴더 `D:\Dev2\auto-grading` · 브랜치 `main`

## 오늘 종료 지점

- 기준 구현 커밋은 `5be8081`이다. 개발계획과 리뷰 문서는 후속 커밋 `8cf5af4`에 있으며, 종료 시 로컬 `main`과 `origin/main` 참조는 모두 `8cf5af4`였다.
- 개발과 최종 독립 리뷰를 마쳤다. 로컬 PostgreSQL과 브라우저에서 혼합 시험의 `6/8 · 75%` → 오답 2문항 재풀이 → `8/8 · 100%` 및 기존 객관식·수동 평가 회귀를 검증했다. 로컬 최종 감사의 `release_ready`는 `true`였다.
- 이 세션에서 운영 Supabase SQL 실행이나 웹 호스팅 배포를 시작하지 않았다. 운영 데이터의 점검 결과는 앞으로 기록한다.
- 최종 리뷰의 커밋 요구는 충족했다. 내일은 운영 백업 시점 확인과 롤백 기준 확인부터 시작한다.

[최종 리뷰](2026-12-18-mixed-subjective-stage4-review.md) · [로컬 검증 결과](2026-12-18-mixed-subjective-stage4-verification.md)

## 내일 첫 작업

1. 운영 Supabase 프로젝트를 확인하고, 적용 전 백업 시점 또는 `auto_grading` 스키마 덤프를 확보한다. 처음 적용할 SQL은 [1단계 스키마 마이그레이션](../db/mixed_subjective_stage1_schema.sql)이다.
2. 마이그레이션 직후 [개발계획의 두 사전 점검 쿼리](2026-12-18-mixed-subjective-development-plan.md#4단계-통합-검수와-배포)를 실행한다. 진행 중 자동 응시의 분모 불일치와 기존 이력 분모 변화가 각각 몇 건인지 기록한다. 과거 응시 중 `total_items = 0`인 건수도 기록한다. 차이가 있으면 원인과 처리 결과를 먼저 확인한다.
3. 점검이 끝나면 [운영 실행 순서](2026-12-18-mixed-subjective-development-plan.md#운영-실행-순서)를 따른다. 응시·채점·성취도 SQL과 학생 답안 HTML을 먼저 적용하고, 이어서 등록 RPC와 관리자 업로드 HTML을 적용한다. 최종 감사에서 `release_ready = true`를 확인하고, 전용 테스트 학생으로 혼합 시험을 끝까지 검증한 뒤 실제 발행한다.

## 롤백 기준

- 혼합 등록을 열기 전에는 학생 응시·채점·이력 RPC와 학생 화면을 직전 구현 버전인 `d08311f` 기준으로 되돌릴 수 있다. 1단계 스키마는 기존 버전과 호환된다.
- 혼합 시험지가 응시 가능한 상태가 된 뒤에는 응시·채점·이력 경로를 유지한 채 수정본을 배포한다. 긴급 중단이 필요하면 새 혼합 등록을 막고 교사 화면에서 해당 과제의 발행 상태를 관리한다.

## VS Code에서 이어가기

기존 대화 제목은 **자동 채점 최근 세션 확인**, 세션 ID는 `01a286d3-ce44-7092-ae70-96ed04224726`이다. 새 대화에서 시작하면 아래 문장을 붙여 넣는다.

> `dev-review/2026-12-18-mixed-subjective-session-handoff.md`를 읽고 최신 운영 적용 기록에서 이어서 진행해 줘. 구현 기준은 `5be8081`이야.

## 2026-12-20 운영 적용 기록

- 배포 전 `auto_grading` 백업 파일을 생성했고, 로컬에서 파일 전체를 읽을 수 있음을 확인했다.
- 1단계 스키마 적용 후 진행 중 자동 응시의 분모 불일치와 기존 이력의 분모 변화가 모두 0건이었다. 사용자가 운영 SQL Editor에서 확인했다.
- 사용자가 [응시 시작 RPC](../db/start_attempt_v2.sql), [1차 제출 RPC](../db/submit_round1_v2.sql), [2차 제출 RPC](../db/submit_round2_v2.sql), [성취도 이력 RPC](../db/course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql)를 운영 SQL Editor에서 적용했다.
- 학생 답안 화면과 관리자 CSV 업로드 화면이 수정된 `5be8081`이 원격 `main`에 포함된 것을 확인했다. 사용자는 GitHub 푸시로 웹 호스팅에 자동 반영되는 구성을 사용한다고 알려 주었다.
- 운영의 [기존 조회 호환 감사](../db/audit_course_enrollment_achievement_stage6_part2b_postcutover.sql)는 학생 9명 기준으로 통계·이력 불일치가 각각 0건이었다. [서울 평가일 감사](../db/audit_course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql)는 이력 82건을 비교했고 함수 계약 및 평가일 정합성 차단 건수가 모두 0건이었다.
- 사용자가 운영 SQL Editor에서 [등록 RPC](../db/create_test_set_from_json.sql)를 적용했고 성공 메시지를 확인했다.
- 운영의 [최종 회귀 감사](../db/audit_answer_item_sections_stage8_final_regression.sql)는 `release_ready = true`였다. 문항 784개와 진행 중 응시 3건을 점검했으며 저장 및 응시 정합성 위반은 0건이었다.

## 세션 종료 상태

- 운영 DB 마이그레이션과 RPC 적용, 사전 점검과 최종 감사까지 완료를 확인했다. 사용자는 전체 작업이 완료된 것으로 판단했다. 운영 웹에서 테스트 학생으로 진행한 화면별 결과는 이 대화에 수치로 공유되지 않았다.
- 다음 세션은 이 상태에서 이어 간다. 운영 화면을 다시 검증할 때는 전용 테스트 학생으로 전체 10문항 중 두 문항을 `S`·`s`로 등록하고, `6/8 · 75%` → 오답 두 문항 재풀이 → `8/8 · 100%`가 학생 화면·교사 화면·성취도 이력에 반영되는지 확인한다.
- 종료 시 로컬 `main`과 GitHub `main`은 모두 `8cf5af4`다. 구현 기준은 `5be8081`이다. 추적 파일의 변경은 0건이며, 이 인수인계 문서와 기존 `auto-grading-handoff.zip`은 로컬 미추적 파일이다.
