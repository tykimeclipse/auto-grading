# 1단계 리뷰: 스키마와 CSV 등록

- 작성일: 2026-12-18
- 대상 변경: [mixed_subjective_stage1_schema.sql](../db/mixed_subjective_stage1_schema.sql)(신규), [schema.sql](../db/schema.sql), [create_test_set_from_json.sql](../db/create_test_set_from_json.sql), [start_attempt_v2.sql](../db/start_attempt_v2.sql) / [start_attempt.sql](../db/start_attempt.sql), [testset-upload-v3.html](../frontend/testset-upload-v3.html)
- 기준 문서: [최종 개발계획](2026-12-18-mixed-subjective-development-plan.md) 1단계, [2차 리뷰](2026-12-18-mixed-subjective-plan-review-2.md)
- 결론: **1단계 구현은 계획과 리뷰 요구사항을 모두 충족합니다. 코드 수정이 필요한 결함은 없습니다.** 다만 **배포 순서 1건은 반드시 지켜야 합니다**(아래 필수 1).
- 리뷰 범위: 코드 정적 검토와 저장소의 기존 CSV 대조입니다. DB에서 직접 실행한 검증은 아닙니다. 실행 검증 결과는 아래 "요청 사항"에 따라 첨부해 주세요.

---

## 확인 결과

| 항목 | 구현 | 판정 |
|---|---|---|
| `item_type` 컬럼 | `NOT NULL DEFAULT 'objective'`, 허용값 CHECK | 통과 |
| 유형 ⇔ 정답 일치 | `CHECK ((item_type = 'subjective') = (answer_key_normalized = 's'))` + 트리거의 `TEST_ITEM_TYPE_ANSWER_KEY_MISMATCH` | 통과. 2차 리뷰 필수 2의 두 경우(주관식+숫자, 객관식+s)를 모두 막습니다. |
| `s`/`S` 허용 | `is_subjective_answer_key`: `^\s*[Ss]\s*$`. 정규화 값은 항상 `s` | 통과. 화면(`trim` 후 `/^[Ss]$/`)과 서버 규칙이 같습니다. |
| 유형 결정 위치 | 등록 RPC가 **`answer_key`로부터 직접** 유형을 정합니다. 화면이 보낸 `item_type`은 쓰지 않습니다. | 통과. 구버전 업로드 화면이 남아 있어도 유형이 잘못 저장되지 않습니다. |
| 객관식 0문항 차단 | 화면 오류 + 서버 `P_ITEMS_NO_OBJECTIVE` | 통과 |
| 잘못된 정답 안내 | 화면은 CSV 행 번호와 함께 표시, 서버는 `P_ITEMS_ANSWER_KEY_INVALID` | 통과. `ss`, `s1`, 빈칸 모두 거부됩니다. |
| 문항 구성 잠금 | 응시가 있는 시험지의 INSERT/DELETE/`item_type` UPDATE를 `TEST_ITEM_COMPOSITION_LOCKED`로 거부 | 통과. 2차 리뷰 권장 2(잠금 범위 확대)를 반영했습니다. `test_set_id` 변경은 기존 `trg_test_items_protect_identity`가 막으므로 문항을 다른 시험지로 옮겨 우회하는 경로도 없습니다. |
| 동시성 | 잠금 트리거는 `test_sets` 행을 `FOR UPDATE`, `start_attempt`는 `FOR KEY SHARE` | 통과. 두 잠금은 충돌하므로 첫 응시 생성과 문항 변경이 직렬화됩니다. READ COMMITTED에서 대기 후 실행되는 `exists(attempts)` / 문항 집계는 새 스냅샷을 쓰므로, 먼저 커밋된 쪽의 결과를 봅니다. |
| 기존 데이터 호환 | 기존 행은 `objective` + 숫자 정규화 값이라 새 CHECK를 통과 | 통과 |
| 기존 CSV 호환 | 저장소의 답안 CSV 6개(118문항)를 새 규칙으로 대조 | **위반 0건** |
| 마이그레이션 순서 | `start_attempt_v2` → 마이그레이션 → `create_test_set_from_json` | 통과. 등록 RPC가 새 컬럼과 함수를 참조하므로 이 순서가 맞습니다. |

정답 검사가 이전보다 엄격해진 점도 의도된 변경으로 판단합니다. 예를 들어 `2|`처럼 끝에 구분자가 남은 값은 예전에는 빈 조각이 조용히 무시된 채 저장됐고, `②` 같은 원문자나 전각 숫자는 알아보기 어려운 DB 제약 오류로 실패했습니다. 이제는 둘 다 등록 단계에서 행 번호와 함께 거부됩니다. 기존 CSV에는 이런 값이 없습니다.

---

## 필수

### 필수 1. 등록 RPC와 업로드 화면은 2단계와 함께 운영에 배포하세요

마이그레이션만 적용하는 것은 안전합니다. 기존 등록 RPC는 `item_type`을 보내지 않으므로 모든 문항이 객관식으로 들어가고, `s`가 들어오면 트리거가 거부합니다. 기존 동작은 바뀌지 않습니다.

반면 **새 `create_test_set_from_json`이나 새 업로드 화면이 먼저 운영에 나가면 혼합 시험지를 등록할 수 있게 됩니다.** 이 시점의 응시·채점은 아직 1단계 이전 코드입니다. 혼합 시험지를 발행하면 다음 일이 생깁니다.

1. 학생 화면에 주관식 문항이 5지선다 버튼으로 표시됩니다. 정답 `s`는 어떤 선택과도 일치하지 않으므로 주관식은 항상 오답이 되고, 결과는 `6/10`이 됩니다.
2. 이렇게 만들어진 응시는 분모 스냅샷이 10입니다. 2단계 배포 후에는 `ATTEMPT_OBJECTIVE_COUNT_MISMATCH`로 제출이 막힙니다.
3. 문항 구성 잠금 때문에 해당 시험지는 고칠 수 없고, 새 시험지로 다시 등록·발행해야 합니다.

운영 규칙("통합 검증 후 발행")만으로 막지 말고, **등록 RPC와 업로드 화면의 운영 배포를 2단계 배포와 같은 시점으로 묶어 주세요.** 개발·테스트 환경에서는 지금 적용해도 됩니다. 마이그레이션 파일 상단 주석의 적용 순서에도 이 조건을 한 줄 추가하세요.

---

## 권장

### 권장 1. 한글 입력 상태의 `ㄴ` 안내

엑셀에서 한글 입력 상태로 S 키를 누르면 `ㄴ`이 입력됩니다. 지금도 행 번호와 함께 오류로 안내되므로 동작상 문제는 없습니다. 다만 화면 오류 문구에 "한/영 전환을 확인해 주세요" 정도를 덧붙이면 원인을 바로 알 수 있습니다. `ㄴ`을 주관식으로 받아 주지는 마세요. 규칙이 늘어나면 서버 규칙과 어긋날 여지만 생깁니다.

### 권장 2. 시험지 삭제 경로 회귀 확인

잠금 트리거 주석은 "부모(`test_sets`) 삭제에 따른 CASCADE는 부모 행이 보이지 않으므로 허용된다"고 설명합니다. 동작 원리상 맞습니다. 다만 응시가 있는 시험지를 삭제하는 경로(관리 화면 또는 직접 SQL)가 실제로 `TEST_ITEM_COMPOSITION_LOCKED` 없이 통과하는지 한 번 실행해 확인해 주세요. 응시가 없는 시험지의 문항 삭제도 함께 확인하면 됩니다.

---

## 요청 사항: 1단계 실행 검증 결과 첨부

이번 리뷰는 코드 기준입니다. 아래 항목을 개발 DB에서 실행한 결과(오류 코드 또는 저장 값)를 이 폴더에 짧게 남겨 주세요. 2단계 리뷰 때 함께 보겠습니다.

| 검증 | 기대 결과 |
|---|---|
| `s`, `S`, ` S ` 정답 등록 | `item_type='subjective'`, `answer_key_normalized='s'` |
| `ss`, `s1`, 빈칸, `2\|` | 화면은 행 번호와 함께 오류, 서버는 `P_ITEMS_ANSWER_KEY_INVALID` 또는 `P_ITEMS_REQUIRED_FIELDS_MISSING` |
| 전체 주관식 CSV | 화면 오류, 서버 `P_ITEMS_NO_OBJECTIVE` |
| 직접 INSERT: `subjective` + `'3'`, `objective` + `'S'` | `TEST_ITEM_TYPE_ANSWER_KEY_MISMATCH` |
| 응시가 있는 시험지에 문항 INSERT / DELETE / `item_type` 변경 | `TEST_ITEM_COMPOSITION_LOCKED` |
| 두 세션에서 첫 응시 생성과 문항 INSERT를 동시에 실행 | 한쪽이 대기 후, 문항 INSERT가 거부되거나 응시가 문항 추가 후에 생성됨 |
| 응시가 있는 시험지 삭제(CASCADE) | 성공 |
| 기존 객관식 CSV 재등록, 복수정답(`2\|4`, `2,4`) | 기존과 같은 정규화 값 |

---

## 다음 단계

필수 1(배포 묶음)을 계획과 마이그레이션 주석에 반영하고 실행 검증 결과를 첨부하면 2단계(응시 시작, 1·2차 채점, 학생 화면)로 넘어가도 됩니다.
