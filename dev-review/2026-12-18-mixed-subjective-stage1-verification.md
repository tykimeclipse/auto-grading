# 혼합 시험지 1단계 실행 검증

2026-12-18 · 임시 로컬 PostgreSQL 17.12와 업로드 화면의 Papa Parse 5.4.1 사용 · [1단계 리뷰](2026-12-18-mixed-subjective-stage1-review.md)

| 검증 | 실행 결과 |
| --- | --- |
| `s`, `S`, ` S `가 섞인 CSV | `item_type = 'subjective'`, `answer_key_normalized = 's'`로 저장. 시험지 전체 문항 수와 표시 순서도 일치. |
| `ss`, `s1`, 빈칸, 끝에 구분자가 있는 `2\|` | 화면 파서에서 CSV 행 번호를 안내. RPC는 `P_ITEMS_ANSWER_KEY_INVALID` 또는 `P_ITEMS_REQUIRED_FIELDS_MISSING` 반환. |
| 전체가 주관식인 CSV | 화면에서 등록 오류 표시. RPC는 `P_ITEMS_NO_OBJECTIVE` 반환. |
| 직접 INSERT에서 주관식과 숫자, 객관식과 `S` 조합 | 두 경우 모두 `TEST_ITEM_TYPE_ANSWER_KEY_MISMATCH` 반환. |
| 기존 응시가 있는 시험지의 문항 INSERT·DELETE·유형 변경 | 각 요청이 `TEST_ITEM_COMPOSITION_LOCKED`로 거부됨. |
| 학생 시험지 링크로 첫 응시와 문항 변경을 동시에 요청 | 문항 추가가 먼저 잠그면 새 응시는 변경 후 문항 수를 저장. 첫 응시가 먼저 잠그면 대기한 문항 추가·삭제가 거부됨. 신규 과제 링크 경로와 기존 과제 재사용 경로로 확인. |
| 응시가 있는 시험지 전체 삭제 및 미응시 시험지의 개별 문항 삭제 | 시험지 전체 삭제의 연쇄 삭제가 정상 처리됨. 미응시 시험지의 문항 삭제 후 전체 문항 수가 갱신됨. |
| 기존 CSV 및 복수정답 | 기존 답안 CSV 6개, 118문항이 파서를 통과. RPC 재등록에서 `2\|4`와 쉼표로 입력한 `2,4` 모두 `2\|4`로 저장. |
| DB 적용 | 기존 스키마에 마이그레이션을 적용한 뒤 재적용해도 정상 동작. 새 스키마에서도 혼합 CSV 등록 성공. |

운영 배포에서는 새 등록 RPC와 업로드 화면을 2단계 응시·채점 RPC 및 학생 화면과 같은 배포로 관리한다. [최종 개발계획](2026-12-18-mixed-subjective-development-plan.md#4단계-통합-검수와-배포)
