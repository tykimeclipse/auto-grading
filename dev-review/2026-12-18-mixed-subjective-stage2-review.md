# 2단계 리뷰: 응시 시작, 1·2차 채점, 학생 화면

- 작성일: 2026-12-18
- 대상 변경: [start_attempt_v2.sql](../db/start_attempt_v2.sql), [submit_round1_v2.sql](../db/submit_round1_v2.sql), [submit_round2_v2.sql](../db/submit_round2_v2.sql)(각 v1 파일도 BOM 외 동일), [student-answer-omr-v4.html](../frontend/student-answer-omr-v4.html)
- 함께 확인: [1단계 실행 검증](2026-12-18-mixed-subjective-stage1-verification.md), [마이그레이션 주석의 배포 묶음 조건](../db/mixed_subjective_stage1_schema.sql)
- 결론: **채점 로직에 결함은 없습니다. 10문항(주관식 2) 시험에서 `6/8 · 75%` → 재풀이 2문항 → `8/8 · 100%`, 1차 만점 시 즉시 완료가 코드상 모두 맞게 동작합니다.** 배포 전 확인 2건(아래 필수)만 지켜 주세요.
- 리뷰 범위: 코드 정적 검토입니다. 2단계 실행 검증 결과는 아직 없으므로 아래 "요청 사항"대로 첨부해 주세요.

1단계 리뷰의 필수 1(등록 RPC·업로드 화면을 2단계와 함께 배포)과 실행 검증 8개 항목은 모두 반영·확인되었습니다.

---

## 채점 흐름 추적

10문항 중 주관식 2문항(객관식 8문항) 시험을 기준으로 코드를 따라가 본 결과입니다.

| 단계 | 코드 동작 | 결과 |
|---|---|---|
| 응시 시작 | 객관식 수를 세어 `attempts.total_items = 8` 저장. 0이면 `NO_OBJECTIVE_ITEMS`로 응시를 만들지 않음. `items`에 `item_type` 포함 | 정상 |
| 학생 화면 1차 | 10줄 모두 표시, 주관식 2줄은 `주관식 · 문제지에 작성`만 표시. 입력·미입력 검사·로컬 복원·payload는 `getInputItems()`(객관식 8개)만 사용 | 정상 |
| 1차 검증 | 스냅샷(8) = 현재 객관식 수(8) 확인 → 주관식 `item_no` 포함 시 `SUBJECTIVE_ITEM_IN_PAYLOAD` → 중복·개수(8)·존재 여부 검사 | 정상 |
| 1차 채점 | 응답 INSERT와 정답 집계를 모두 `item_type='objective'`로 제한. 분모 = 스냅샷 8 | 6개 정답 → `6/8 · 75%`, 재풀이 목록 = 틀린 객관식 2개 |
| 요약 재계산 | `refresh_attempt_summary`가 `attempts.total_items`(8)로 다시 계산 | submit 결과와 같은 75%. 1차 설계 리뷰 ③의 "상태 꼬임"이 생기지 않습니다. |
| 2차 검증 | 주관식 포함 시 거부, 1차 객관식 오답 수(2)와 개수 일치, 각 문항이 1차 객관식 오답인지 확인 | 정상 |
| 2차 채점 | 1차 정답 6 + 2차 정답 2 = 8, 분모 8 | `8/8 · 100%` → `completed`, 트리거가 `auto_completed_round2`로 닫음 |
| 1차 만점 | 정답 8, wrong 0 → `completed`, `completed_at` 기록. 요약 재계산도 100% | 트리거가 `auto_completed_round1`로 닫음. 재풀이 목록 비어 있음 |
| 오류 시 | 모든 검사가 응답 INSERT·상태 UPDATE 전에 예외를 던지므로 트랜잭션 전체 롤백 | 제출 내용과 응시 상태 불변 |

그 밖에 확인한 사항:

- **교사 최종점수 상한**: `teacher_save_final_score`가 `attempts.total_items`를 쓰므로 코드 수정 없이 8로 제한됩니다.
- **재풀이 목록 정렬**: `item_no` 순에서 `display_order` 순으로 바뀌었습니다. 섹션이 있는 시험에서 화면 순서와 맞추기 위한 변경이고, 학생 화면은 이 목록을 포함 여부 판단에만 쓰므로 부작용이 없습니다.
- **학생 화면 타입 일치**: `retryItemNos`는 모든 대입 지점(응시 시작, 1·2차 결과)에서 문자열로 변환되고, `getVisibleItems`도 문자열로 비교하므로 재풀이 문항이 빠지는 일이 없습니다.
- **`start_attempt_by_test_set`**: 내부에서 `start_attempt`를 호출하므로 같은 분모 규칙이 적용됩니다.
- **오류 안내**: `ATTEMPT_OBJECTIVE_COUNT_MISMATCH`, `SUBJECTIVE_ITEM_IN_PAYLOAD`, `NO_OBJECTIVE_ITEMS`가 모두 "선생님께 문의" 안내로 연결되어 있습니다.

---

## 필수

### 필수 1. 배포 직전에 진행 중 응시의 분모를 점검하세요

이제 1·2차 제출은 시험지 전체 수가 아니라 **응시 스냅샷**을 분모로 쓰고, 스냅샷이 현재 객관식 수와 다르면 제출을 거부합니다. 기존 시험지는 모두 객관식이라 보통은 같습니다. 다만 배포 시점에 진행 중인 응시 가운데 스냅샷이 다른 행(예: `total_items = 0`인 과거 응시)이 있으면, 그 학생은 배포 직후 제출이 막힙니다.

마이그레이션을 적용한 뒤, 새 submit RPC를 적용하기 **전에** 아래 쿼리 결과가 0건인지 확인해 주세요.

```sql
select a.id, a.status, a.total_items,
       count(ti.id) filter (where ti.item_type = 'objective') as objective_count
from auto_grading.attempts a
join auto_grading.test_sets ts
  on ts.id = a.test_set_id and ts.source_type <> 'manual'
left join auto_grading.test_items ti
  on ti.test_set_id = a.test_set_id
where a.status in ('in_progress', 'awaiting_retry')
group by a.id
having a.total_items is distinct from
       count(ti.id) filter (where ti.item_type = 'objective');
```

0건이 아니면 해당 응시를 교사 화면에서 초기화하거나, 학생이 제출을 마친 뒤에 배포하세요. 이 쿼리를 4단계 배포 절차에 넣어 주세요.

### 필수 2. 혼합 등록은 3단계(성취도 이력)까지 배포된 뒤에 여세요

2단계까지만 배포된 상태에서 혼합 시험지를 발행하면 채점과 교사 화면은 `6/8`로 맞게 나옵니다. 하지만 성취도 이력(`_student_achievement_history_core`)은 아직 `count(test_items)`(10)를 먼저 쓰므로 학생 이력에는 `6/10 · 75%`로 보입니다. 1단계 리뷰의 배포 묶음 조건을 **"등록 RPC·업로드 화면은 2단계와 3단계가 모두 배포된 뒤에 운영에 연다"**로 넓혀 주세요. 마이그레이션 주석과 계획 4단계에도 같은 문구가 필요합니다.

---

## 참고: 의도된 동작 변화

### 수동 평가 과제 링크를 학생이 직접 열었을 때

수동 평가(`source_type='manual'`)는 `test_items`가 없으므로, 아직 응시 기록이 없는 수동 과제를 학생이 답안 입력 링크로 열면 이제 `NO_OBJECTIVE_ITEMS` → "선생님께 문의" 안내가 나옵니다. 예전에는 문항이 0개인 빈 응시가 만들어졌습니다. 빈 응시가 생기지 않는 편이 낫다고 보지만, 수동 평가 응시는 교사의 점수 입력(`teacher_upsert_manual_score`)으로만 만들어진다는 점을 4단계에서 한 번 확인해 주세요. 교사가 이미 점수를 입력한 수동 과제는 기존 응시를 재사용하므로 영향이 없습니다.

---

## 권장

- **목업 데이터에 주관식 추가**: [student-answer-omr-v4.html](../frontend/student-answer-omr-v4.html)의 목업 문항(`CONFIG.USE_MOCK`)에 주관식 1~2개를 넣어 두면, DB 없이도 화면 표시와 입력 제외를 확인할 수 있습니다.
- **null `item_no`의 오류 코드**: payload에 `item_no`가 빠진 원소가 있으면 지금은 `DUPLICATE_ITEM_NO_IN_PAYLOAD`로 거부됩니다. 거부되므로 안전하지만, 원인을 바로 알 수 있게 별도 코드로 나눌 수 있습니다. 급하지 않습니다.

---

## 요청 사항: 2단계 실행 검증 결과 첨부

4단계 표 가운데 2단계에 해당하는 항목을 개발 DB와 학생 화면에서 실행한 결과를 1단계처럼 이 폴더에 남겨 주세요.

| 검증 | 기대 결과 |
|---|---|
| 10문항(주관식 2), 객관식 6개 정답 | 1차 `6/8 · 75%`, 재풀이 2문항. 2문항을 맞히면 `8/8 · 100%`, `completed` |
| 객관식 8개 모두 정답 | 1차에서 즉시 `completed`, `completed_at` 기록, 과제 `auto_completed_round1` |
| 새로고침(1차 입력 중, 재풀이 대기 중) | 주관식 줄 표시 유지, 입력 복원과 재풀이 대상 일치 |
| 섹션마다 같은 표시 번호가 있는 혼합 시험 | 원래 순서로 표시, 내부 번호 기준으로 올바른 객관식만 채점·재풀이 |
| 1·2차 payload에 주관식 `item_no` 직접 포함 | `SUBJECTIVE_ITEM_IN_PAYLOAD`, 상태 불변, 주관식 `responses` 0건 |
| 스냅샷 불일치(DB에서 `total_items`를 임의로 바꿔 재현) | `ATTEMPT_OBJECTIVE_COUNT_MISMATCH`, 학생 화면 문의 안내, 상태 불변 |
| 교사 최종점수 9 입력 | 거부(상한 8) |
| 기존 객관식 시험 | 1·2차 채점, 재풀이, 교사 화면이 배포 전과 같음 |

---

## 다음 단계

필수 1(배포 전 점검 쿼리)과 필수 2(혼합 등록 개방 조건)를 계획과 마이그레이션 주석에 반영하고 실행 검증 결과를 첨부하면 3단계(성취도 이력)로 넘어가도 됩니다. 3단계 리뷰에서는 [2차 리뷰](2026-12-18-mixed-subjective-plan-review-2.md)의 필수 1(분모 0인 과거 응시, 분모 CTE 단일화)을 중점적으로 보겠습니다.
