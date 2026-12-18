# 2차 리뷰: 객관식·주관식 혼합 시험지 개발계획 (수정본)

- 작성일: 2026-12-18
- 대상: [2026-12-18-mixed-subjective-development-plan.md](2026-12-18-mixed-subjective-development-plan.md)
- 이전 리뷰: [2026-12-18-mixed-subjective-plan-review.md](2026-12-18-mixed-subjective-plan-review.md)
- 결론: **1차 리뷰의 5개 항목이 모두 반영되었습니다. 아래 2가지 필수 보완을 넣고 1단계를 시작하세요.** 나머지는 권장 사항입니다.

정규화 트리거(`trg_test_items_normalize_answer_key`)를 짚은 것은 정확합니다. 1차 리뷰에서 "RPC에서 분기"라고 쓴 부분은 트리거가 INSERT·UPDATE마다 덮어쓰므로 트리거에서 처리하는 것이 맞습니다.

---

## 1차 리뷰 반영 확인

| 1차 리뷰 항목 | 수정 계획 | 판정 |
|---|---|---|
| ① 분모 위치 | `attempts.total_items` = 객관식 수, `test_sets.total_items` = 전체 수 유지 | 반영 |
| ② 1차 오답 목록 | `LEFT JOIN` 집계를 객관식으로 제한 | 반영 |
| ③ 1·2차 분모 | 둘 다 `v_attempt.total_items` + 스냅샷 일치 검사 | 반영 |
| ④ 성취도 이력 파일 | `stage7_part3` 기준, `Asia/Seoul` 유지 | 반영(아래 필수 1 보완) |
| ⑤ `S` 정규화 | 트리거에서 `s` 저장, 주관식 payload 거부 | 반영(아래 필수 2 보완) |
| 계획 추가 사항 | 유형 변경 잠금, 객관식 0개 방어, `item_type` 반환, 검증 시나리오 | 반영 |

---

## 필수 보완

### 필수 1. 이력 분모를 바꿀 때 `attempts.total_items = 0`인 행을 걸러야 합니다

`attempts.total_items`의 기본값은 0이고([schema.sql:214](../db/schema.sql#L214)), [start_attempt_v2.sql:81](../db/start_attempt_v2.sql#L81)에 "과거 legacy attempt는 자동 보정하지 않는다"고 적혀 있습니다. 현재 이력 함수가 `nullif(tic.item_count, 0)`를 **먼저** 쓰는 것도 이런 행을 피하려는 이유로 보입니다.

수정 계획대로 "자동 시험은 응시 스냅샷을 우선"하면서 `coalesce(la.attempt_total_items, ...)`로만 쓰면, 스냅샷이 0인 과거 응시는 분모가 0이 됩니다. 그러면 과거 이력이 `x/0`으로 보이거나, 점수 재계산 분기가 `null`로 떨어집니다.

- 분모는 `coalesce(nullif(la.attempt_total_items, 0), <시험지 객관식 수>, ts.total_items)` 순서로 정하세요.
- 수동 평가는 `test_items`가 없어 객관식 수 CTE가 비거나 0이 됩니다. 여기에도 `nullif(..., 0)`를 써야 `ts.total_items`로 넘어갑니다.
- 현재 같은 `coalesce`가 이력 함수 안에 10번 넘게 반복됩니다. 계획에 쓴 대로 **분모를 CTE 컬럼 하나로 한 번만 계산**하고, 이후 모든 분기에서 그 컬럼을 참조하세요.
- 배포 전 확인 쿼리: `select count(*) from auto_grading.attempts where total_items = 0;` 결과가 0건이 아니면 해당 행이 이력에서 기존과 같게 나오는지 검증 시나리오에 넣으세요.

### 필수 2. `item_type`과 `answer_key_normalized`가 어긋나지 않도록 DB 제약을 거세요

계획은 "등록 RPC에서 유형을 결정하고, 트리거에서 주관식 정규화 값을 `s`로 저장"합니다. 유형을 정하는 곳(RPC)과 정답을 정하는 곳(트리거)이 나뉘어 있어서 다음 경우를 막지 못합니다.

- `item_type='subjective'`인데 `answer_key_raw='3'`인 경우: 트리거가 `item_type`만 보고 `s`를 저장하면 원래 정답 `3`이 **오류 없이 사라집니다.**
- `item_type='objective'`인데 `answer_key_raw='s'`인 경우: 정규화 결과가 `''`이 되어 기존 제약에 걸리므로 이쪽은 실패합니다(안전함).

보완 방법:

- 제약을 추가합니다: `check ((item_type = 'subjective') = (answer_key_normalized = 's'))`
- 트리거에서 `item_type='subjective'`인데 `answer_key_raw`가 주관식 표식이 아니면 예외를 냅니다.

이렇게 하면 어떤 경로로 들어와도 "주관식 ⇔ 정답 표식 `s`"가 항상 성립합니다. 1차 채점의 `is_correct` 계산이 이 일관성에 기대고 있으므로 중요합니다.

---

## 권장 사항

### 결정 사항. 주관식 표식은 `s`와 `S`를 모두 받습니다 (원장님 확정)

계획의 "소문자 `s`만 인정, 대문자 `S`는 거부"를 다음과 같이 바꿉니다.

- `answer_key`의 앞뒤 공백을 제거한 뒤 `s` 또는 `S` 한 글자면 주관식으로 인정합니다.
- 저장되는 정규화 값은 항상 소문자 `s`로 통일합니다. `answer_key_raw`에는 입력한 그대로 남겨도 됩니다.
- 업로드 화면, `create_test_set_from_json`, 정규화 트리거가 모두 같은 규칙(대소문자 무시)을 따라야 합니다. 필수 2의 트리거 검사도 `lower(btrim(answer_key_raw)) = 's'` 기준으로 작성하세요.
- 빈칸, `ss`, `s1`처럼 `s` 한 글자가 아닌 값은 계획대로 행 번호와 함께 오류로 안내합니다.

### 권장 2. 유형 변경 잠금 범위

"첫 응시가 생긴 시험지는 문항 유형 변경을 DB에서 막는다"를 **객관식 수가 바뀌는 모든 변경**으로 넓히세요. `item_type` UPDATE뿐 아니라 응시가 있는 시험지에 대한 `test_items` INSERT·DELETE도 해당합니다. 필수 2의 제약이 있으면 `answer_key_raw` 변경으로 유형이 바뀌는 경로는 자동으로 막힙니다.

### 권장 3. 2차 재개 목록은 이미 안전합니다

[start_attempt_v2.sql:185-198](../db/start_attempt_v2.sql#L185-L198)의 `awaiting_retry` 재개 목록은 `responses`의 1차 오답만 읽습니다. 주관식 응답이 생기지 않으면 별도 필터는 필요 없고, `items` JSON에 `item_type`만 추가하면 됩니다. 계획 2단계 3번째 항목의 "2차 재개 목록에도 같은 기준"은 회귀 확인 대상으로만 두면 됩니다.

### 권장 4. 스냅샷 불일치 오류 코드

`submit_round1/2`의 "저장된 분모 = 현재 객관식 수" 검사가 실패하면 학생은 제출할 수 없습니다. 권장 2의 잠금이 있으면 실제로는 일어나지 않아야 하지만, 일어났을 때 원인을 바로 알 수 있도록 `ATTEMPT_OBJECTIVE_COUNT_MISMATCH` 같은 고유 오류 코드를 쓰세요. 학생 화면에는 "선생님께 문의" 안내를 표시하면 됩니다.

---

## 검증 시나리오 추가

계획의 4단계 표에 아래 두 줄을 추가하세요.

| 시나리오 | 통과 기준 |
|---|---|
| `attempts.total_items = 0`인 과거 응시 | 성취도 이력의 문항 수와 점수가 배포 전과 같다. |
| `item_type`과 정답 불일치 입력 | `subjective` + 숫자 정답, `objective` + `s` 모두 DB에서 거부된다. |
| 주관식 표식 대소문자 | `s`, `S`, ` S `(앞뒤 공백) 모두 주관식으로 등록되고 정규화 값은 `s`다. `ss`, `s1`, 빈칸은 거부된다. |

계획 4단계 표의 "CSV 검증과 응시 방어" 행에 있는 "대문자 `S` … 거부된다"는 위 결정 사항에 맞게 "빈칸, 전체 주관식 CSV는 거부된다"로 고쳐야 합니다.

---

## 다음 단계

필수 1·2와 주관식 표식 결정 사항(`s`/`S` 모두 허용)을 계획에 반영하면 1단계(스키마·CSV 등록)를 시작해도 됩니다. 계획대로 1단계 완료 시점에 문항 유형·정규화 규칙(트리거, 제약, 잠금 범위)을 다시 리뷰하겠습니다.
