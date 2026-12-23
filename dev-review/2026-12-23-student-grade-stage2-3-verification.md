# 학생 학년 변경 2·3단계 검증과 전환 순서

2026-12-23 · [개발계획](2026-12-23-student-grade-change-development-plan.md) · [배포 기록](student-grade-deployment-log.md)

**현재 상태** 1단계 운영 검증은 통과했다. 2단계 SQL과 3단계 화면은 로컬에서 검증했다. 새 학년 변경은 운영 적용 전이다. 2단계부터 기존 학생 종합관리 탭의 전체 저장 요청은 새로고침 안내와 함께 거부된다. SQL과 화면을 같은 작업 시간에 전환한다.

## 운영 적용 순서

1. 관리자 편집·등록과 시트 가져오기를 잠시 멈춘다. 기존 응시를 강제로 종료하지 않는다. 호스팅의 이전 화면과 운영 수정·활성·삭제 함수 정의 및 권한을 별도 복구 위치에 보관한다. 아래 백업용 조회 결과를 채팅이나 저장소에 올리지 않는다.
2. 운영 SQL Editor에서 [student_grade_stage2_rpcs.sql](../db/student_grade_stage2_rpcs.sql) 전체를 한 번 실행한다. 실패 시 다음 단계로 넘어가지 않는다. 이미 적용한 1단계 파일과 기존 일괄 권한 SQL, 구버전 학생 관리 SQL은 다시 실행할 필요가 없다.
3. [audit_student_grade_stage2_rpcs.sql](../db/audit_student_grade_stage2_rpcs.sql)만 별도로 실행한다. `rpc_contracts`, `write_guards`, `history_integrity`의 `contract_passed`가 모두 true여야 한다. 새 변경 전에는 `history_entries=0`이 예상된다. 권한 오류나 불일치가 있으면 편집을 중지한 상태에서 원인을 확인한다.
4. 아래 파일을 기존 호스팅에 배포한다. 브라우저 캐시를 비우고 열어 둔 관리자 탭을 새로고침한다. 시트 입력을 사용 중이라면 해당 Apps Script의 학생 등록 검증도 동기화한다.
5. 관리자 로그인 후 학생 상세에서 현재 학년과 이력 조회, 변경 창 열기·취소를 확인한다. 저장·정정·실패 검증은 별도 테스트 환경의 가상 학생을 사용한다. 운영 데이터에 시험 변경을 남기지 않는다. 관리자 UID가 없는 SQL Editor에서 관리자 쓰기 RPC를 직접 호출하지 않는다.
6. [1단계 감사](../db/audit_student_grade_stage1_schema.sql)와 [2단계 감사](../db/audit_student_grade_stage2_rpcs.sql)를 재확인한다. 합계는 신규 응시·제출을 고려해 비교한다. 문제가 생기면 쓰기를 멈추고 이미 생성된 이력과 응시 학년을 보존한다. 예전 전체 저장 함수를 다시 활성화하지 않는다.

### 복구용 조회

운영 백업에 함수 정의·소유자·권한이 포함되지 않을 때 사용하는 읽기 전용 조회다. 결과는 개인정보가 포함될 수 있는 내부 관리 자료로 보관한다.

```sql
select p.oid::regprocedure as signature, pg_get_userbyid(p.proowner) as owner_name,
       coalesce(p.proacl, acldefault('f', p.proowner)) as original_acl,
       pg_get_functiondef(p.oid) as original_definition
from pg_proc p
where p.pronamespace='auto_grading'::regnamespace and p.prokind='f'
  and p.proname in ('teacher_update_student_metadata',
                    'teacher_set_student_active_state',
                    'teacher_delete_student_safely')
order by 1;
```

### 배포 파일

| 파일 | 변경점 |
| --- | --- |
| [학생 종합관리](../frontend/student-management.html) | 기본정보 부분 수정, 개별 진급·정정, 이력 조회, 초등 필터, 저장 충돌 처리 |
| [학생 등록](../frontend/student-registration-v8-write-path-grade-labels.html) | 삭제 확인 및 차단 안내 |
| [발행](../frontend/teacher-assignments-linked-v3-issue-only-compact.html) · [발행 현황](../frontend/teacher-assignment-management.html) · [학생 성취도](../frontend/student-achievement-v2.html) | 학생의 현재 학년과 시험 내용 학년 구별 |
| [시트 등록 스크립트](../frontend/student_regist.js) | 비표준 학년은 전송 전 행별 등록 오류로 표시 |

## 구현 결정

- 운영에 확인된 8인자 전체 저장 함수는 쓰지 않고 `CLIENT_UPDATE_REQUIRED`를 반환한다. 미확인 오버로드가 발견되면 전환을 중단한다. 구버전 [설치 파일](../db/student_management_rpcs.sql)은 학년 이력 테이블이 있으면 처음부터 중단한다. 최신 수강 조회 함수는 그대로 둔다.
- 학생 행 잠금과 원래 수정 시각을 이용해 충돌을 검사한다. 진급·정정은 이력 추가와 현재값 변경을 한 트랜잭션에서 처리한다. 새 이력과 연결되지 않은 학년 변경은 트리거가 거부한다. 성별·연락처·주소는 기본정보 편집 시 실제로 수정한 값만 보낸다.
- 공통 INSERT 트리거가 관리자 등록과 시트 등록에 동일한 학년 기준을 적용한다. 기존 `create_student` 두 함수의 권한과 API 노출 설정은 바꾸지 않았다. 익명 호출 권한 검토는 별도 과제로 남아 있다.
- 학년 이력뿐 아니라 미응시 과제가 남은 학생도 삭제를 막는다. 기존 화면에 안내된 과제 보호 규칙을 DB 검사에 포함해 과제의 연쇄 삭제를 방지한다.

## 로컬 검증 결과

| 검증 | 결과 |
| --- | --- |
| PostgreSQL 17, 2회 적용 | 학생·응시 기존 필드 유지, 2단계 감사 3행 통과. 테스트에서 익명 실행 권한을 추가하자 감사가 실패했다. |
| 권한·정보 노출 | 테스트용 인증 함수로 UID 누락과 비관리자 거부, 오류 원문 비노출, 이력 응답의 처리자 UUID 제외를 확인했다. 실제 관리자 세션은 배포 후 확인한다. |
| 날짜·학년 | 초6→중1, 중3→고1, 미상 정정, 같은 날 정정 통과. 고3 진급, 단계 건너뛰기, 동일 학년, 미래·등록 전·직전 적용일 이전은 거부했다. |
| 경쟁·실패 | 같은 버전으로 두 연결에서 동시 변경 시 한 건 성공, 한 건 충돌, 이력 1건이었다. 이력 INSERT 뒤 학생 UPDATE가 0행이 되도록 유도했을 때 이력도 롤백됐다. |
| 기본정보·삭제 | 누락 필드 유지와 명시적 NULL 삭제, 학년·코드·잘못된 유형 거부, 구버전 저장 거부, 이력만 있는 학생의 삭제 차단과 무이력 삭제를 확인했다. |
| 신규 등록 | 관리자와 시트의 DB 등록 함수를 각각 12개 학년으로 실행해 총 24건을 확인했다. 시트의 누락·비표준 학년은 DB에서 거부됐다. |
| Chrome | 외부 요청을 차단하고 가상 RPC로 성별 10종 × 학년 11종을 검증했다. 연락처만 전송, 학년 정정·이력, 진급, 필터 해제, 휴원 직후 재조회, 충돌·취소, 저장 후 재조회 실패 안내, 375px 화면에서의 변경 저장을 확인했다. |

운영 호스팅과 Supabase를 연결한 브라우저 검증, 전체 성취도·채점 회귀 검수는 아직 완료하지 않았다.
