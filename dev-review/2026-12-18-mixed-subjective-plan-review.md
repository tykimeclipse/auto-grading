# 리뷰: 객관식·주관식 혼합 시험지 지원 개발계획

- 작성일: 2026-12-18
- 대상: 혼합 시험지 개발계획(1. 문항 유형과 CSV 등록 → 4. 통합 검증과 배포)
- 결론: **방향은 맞습니다. 아래 5가지를 계획에 명시한 뒤 진행하세요.**

"주관식은 응답을 만들지 않고, 응시별 분모는 객관식 수로 한다"는 큰 방향에는 문제가 없습니다. 다만 현재 코드에서 **분모가 세 군데에서 따로 정해지고 있습니다**(submit 함수의 로컬 변수, `attempts.total_items`, 성취도 이력의 `count(test_items)`). 계획서의 "같은 기준을 적용합니다"만으로는 하나를 빠뜨리기 쉬운 구조입니다.

---

## 1. 점수 산정 로직 검토

### ① 분모를 어디에 둘지 확정해야 합니다 (가장 중요)

계획서의 "시험지 전체 문항 수와 응시별 채점 분모를 구분"은 두 가지로 해석될 수 있습니다. **`attempts.total_items`의 의미를 "채점 대상(객관식) 문항 수"로 바꾸고, 새 컬럼은 만들지 않는 쪽**을 권합니다. 이 값을 이미 분모로 쓰고 있는 곳이 많기 때문입니다.

- [refresh_attempt_summary.sql:45-52](../db/refresh_attempt_summary.sql#L45-L52): 1·2차 % 재계산
- [teacher_score_and_state_rpcs.sql:141-150](../db/teacher_score_and_state_rpcs.sql#L141-L150): 교사 최종점수 상한과 % 계산
- [teacher_list_assignments_v2.sql:214](../db/teacher_list_assignments_v2.sql#L214): 교사 화면 `x/total`과 만점 판정
- 성취도 통계 core(`_student_achievement_stats_core`), 대단원 성취도([stage7_part2:12](../db/course_enrollment_achievement_stage7_part2_major_unit_achievement.sql#L12)는 "모든 분모 = attempts.total_items"로 명시되어 있음)
- 학생 화면 [student-answer-omr-v4.html:710](../frontend/student-answer-omr-v4.html#L710): % × total_items로 정답 수를 역산

이 방식이면 위 경로들은 손대지 않아도 6/8이 나옵니다. 반면 별도 컬럼을 추가하면 이 모든 곳을 고쳐야 하고, 하나라도 빠지면 6/10이 됩니다.

`test_sets.total_items`는 **전체 문항 수(10)로 그대로 두세요.** 1차 제출의 정합성 검사(`TEST_SET_ITEM_COUNT_INCONSISTENT`)와 수동평가가 이 값을 씁니다. 객관식 수는 `start_attempt`에서 `count(test_items where item_type='objective')`로 구해 `attempts.total_items`에 저장하면 됩니다. 시험지 단위 컬럼이 필요하면 별도로 추가할 수 있습니다.

### ② `submit_round1`의 오답 목록이 주관식을 오답으로 셉니다

[submit_round1_v2.sql:177-192](../db/submit_round1_v2.sql#L177-L192)는 `test_items LEFT JOIN responses`에서 응답이 없는 문항을 `coalesce(is_correct,false)=false`로 오답 처리합니다. 분모만 고치고 여기를 그대로 두면 주관식 2개가 `retry_item_nos`에 들어갑니다. 그러면 2차에 주관식이 표시되고, 학생이 제출하면 `INVALID_RETRY_ITEM_SET` 오류가 납니다.

→ 이 쿼리에 `ti.item_type = 'objective'` 필터가 반드시 필요합니다.

### ③ 1·2차 제출이 분모를 `test_sets.total_items`에서 읽습니다

[submit_round1_v2.sql:51](../db/submit_round1_v2.sql#L51)과 [submit_round2_v2.sql:51](../db/submit_round2_v2.sql#L51)이 해당 부분입니다. 둘 중 하나만 고치면 상태가 꼬입니다. 예를 들어 10문항(주관식 2) 시험지에서 객관식 8개를 모두 맞힌 경우:

1. submit 함수는 10 기준으로 계산합니다(wrong=2). 그래서 `awaiting_retry`와 `current_round=2`를 저장하고 주관식 2개를 재풀이로 반환합니다.
2. 바로 뒤에 호출되는 `refresh_attempt_summary`는 `attempts.total_items`(8) 기준으로 `first_score_percent=100`을 다시 저장합니다.
3. 이 저장으로 [trg_attempts_apply_auto_status_before](../db/trg_attempts_apply_auto_status_before.sql#L83-L84)가 status를 `completed`로 바꾸고 과제를 닫습니다(`auto_completed_round1`). 반면 `completed_at`은 null로 남고, 학생 화면은 재풀이 화면을 띄웁니다.

→ submit 함수도 **attempt 스냅샷(`v_attempt.total_items`)을 분모로** 쓰도록 바꾸세요. 여기에 "스냅샷 = 현재 객관식 문항 수"인지 확인하는 방어 검사를 추가하는 것을 권합니다. payload 개수 검사(`PAYLOAD_ITEM_COUNT_MISMATCH`)도 같은 값과 비교해야 합니다.

### ④ 성취도 이력은 수정할 파일이 다릅니다

계획에서 짚은 [stage6_part2a:263](../db/course_enrollment_achievement_stage6_part2a_course_achievement.sql#L263)이 아니라, `_student_achievement_history_core`의 현재 운영 정의는 [stage7_part3:87-157](../db/course_enrollment_achievement_stage7_part3_history_event_date_timezone.sql#L87-L157)에서 덮어쓴 버전입니다. **stage6 파일을 고쳐서 재실행하면 타임존 수정이 되돌아갑니다.**

이 함수는 `count(test_items)`(`tic.item_count`)를 스냅샷(`la.attempt_total_items`)보다 **먼저** 씁니다. 그래서 `total_items`가 10으로 나옵니다. 퍼센트는 저장된 값(75%)을 쓰므로 화면에는 "6/10 · 75%"처럼 어긋나게 표시됩니다.

→ `coalesce` 우선순위를 `la.attempt_total_items`가 먼저 오도록 바꾸거나, `test_item_counts` 집계에서 객관식만 세도록 고쳐야 합니다. 파일 내 `coalesce(nullif(tic.item_count, 0), la.attempt_total_items, ts.total_items ...)`는 모두 같은 방식으로 수정해야 합니다.

### ⑤ `S`를 그대로 넣으면 등록이 실패합니다

[normalize_answer_key](../db/schema.sql#L28-L50)는 숫자만 남기므로 `'S'`는 `''`이 됩니다. 그러면 `chk_test_items_answer_key_normalized_not_empty` 제약에 걸립니다.

- `create_test_set_from_json`에서 주관식은 따로 분기해야 합니다(`item_type='subjective'`, `answer_key_normalized`에는 `'S'` 같은 표식).
- 학생 답은 정규화 후 숫자만 남으므로 `'S'`와 우연히 일치할 일은 없습니다. 그래도 서버는 **주관식 item_no가 payload에 들어오면 거부**해야 합니다(1·2차 모두). 그래야 주관식 응답 행이 아예 생기지 않습니다.
- 대소문자(`s`)를 허용할지 정해 두세요. 업로드 화면([testset-upload-v3.html:1184](../frontend/testset-upload-v3.html#L1184))의 검증도 같은 규칙을 따라야 합니다.

---

## 2. 계획에서 줄여도 되는 부분

- **교사 오답 목록과 오답노트 연동**은 `responses` 테이블만 읽습니다([teacher_get_attempt_wrong_answers.sql:72-75](../db/teacher_get_attempt_wrong_answers.sql#L72-L75), `mistake_notes_omr_bridge.sql`). 주관식 응답이 생기지 않으면 수정할 필요가 없고, 회귀 확인만 하면 됩니다.
- **교사 점수 보정, 성취도 통계·대단원 집계, 교사 목록**은 ①을 택하면 코드 변경 없이 맞게 나옵니다. 교사 최종점수 상한도 자동으로 8이 됩니다.
- **수동평가**는 `source_type='manual'`로 완전히 분리되어 있어 영향이 없습니다([teacher_upsert_manual_score_v2.sql:89](../db/teacher_upsert_manual_score_v2.sql#L89)).
- **기존 응시 기록**은 모두 객관식 시험지라 스냅샷이 이미 객관식 문항 수와 같습니다. `item_type`의 기본값만 `'objective'`로 백필하면 됩니다.

---

## 3. 계획서에 추가할 것

1. **1단계**: 문항 유형은 **응시가 생긴 뒤에는 바꿀 수 없다**는 원칙을 명시합니다. 바뀌면 스냅샷이 어긋납니다.
2. **2단계**
   - `start_attempt`에서 객관식이 0개이면 오류를 내도록 방어합니다. `first_score_percent`가 NOT NULL이라 0으로 나누는 경로를 막아야 합니다(등록 단계 차단과 별개로).
   - `start_attempt` 응답의 `items`에 `item_type`을 포함합니다.
   - 학생 화면의 `activeItems`, 미입력 검사(`getMissingItems`), 제출 payload에서는 주관식을 뺍니다.
3. **4단계 검증 시나리오에 추가**
   - 객관식 만점 → 1차에서 즉시 `completed`, `completed_at` 기록, 과제 닫힘(`auto_completed_round1`), 재풀이 목록 없음
   - 주관식 item_no를 직접 넣은 1·2차 payload → 거부
   - 성취도 이력 화면에서 `6/8 · 75%` 표시
   - 교사 목록의 만점 판정, 교사 최종점수 입력 상한(8)
   - 응답 테이블에 주관식 행이 0건인지 확인

---

## 4. 최소 수정 범위 요약

| 구분 | 대상 | 변경 |
|---|---|---|
| 스키마 | `test_items` | `item_type` 컬럼 추가(기본 `'objective'`, 기존 행 백필) |
| 등록 | `create_test_set_from_json`, `testset-upload-v3.html` | `S` → 주관식 분기, 객관식 0개 차단, 미리보기 |
| 응시 시작 | `start_attempt` | `attempts.total_items` = 객관식 수, 0개 방어, `item_type` 반환 |
| 1차 채점 | `submit_round1` | 분모를 스냅샷으로, payload 검사를 객관식 기준으로, 오답 목록에 객관식 필터, 주관식 payload 거부 |
| 2차 채점 | `submit_round2` | 분모를 스냅샷으로, 주관식 payload 거부 |
| 성취도 이력 | `stage7_part3`의 `_student_achievement_history_core` | 분모 우선순위 수정(stage6 파일 재실행 금지) |
| 학생 화면 | `student-answer-omr-v4.html` | 주관식 안내 표시, 입력·미입력 검사·payload에서 제외 |
| 변경 불필요 | refresh_attempt_summary, 교사 점수 보정, 교사 목록, 통계·대단원 core, 오답 목록, 오답노트, 수동평가 | 회귀 확인만 |
