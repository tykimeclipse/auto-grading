# 보안 점검 및 권한 보완 작업일지

2026-12-30 · 대상: DB 함수와 권한, 프런트엔드 HTML/JS, 공개 저장소

**현재 상태: 완료(2027-01-01)** 1~3번 문제는 운영 DB에서 막았고, 화면 수정과 정답 CSV 제외도 사이트에 반영했다(`0025ca5`). 운영자가 점검 SQL 결과와 관리자 화면, 학생 링크가 정상임을 확인했다. 선택 사항은 [남은 작업](#남은-작업)에 있다.

이 문서에는 [코드 리뷰](2026-12-30-security-admin-gate-review.md)를 검토한 뒤 고친 내용도 포함했다.

| 파일 | 역할 |
| --- | --- |
| [security_admin_gate.sql](../db/security_admin_gate.sql) | 관리자 검사 추가, 쓰지 않는 공개 함수의 실행 권한 회수 |
| [audit_security_admin_gate.sql](../db/audit_security_admin_gate.sql) | 적용 전후 점검. SELECT만 수행하며 학생 이름과 이메일은 출력하지 않음 |

## 발견한 문제

| 번호 | 위험도 | 문제 | 처리 |
| --- | --- | --- | --- |
| 1 | 심각 | 관리자가 아닌 가입자도 일부 관리자 함수를 쓸 수 있음 | 운영 적용 완료 |
| 2 | 높음 | 시험 ID와 학생코드만으로 다른 학생 이름의 응시를 시작할 수 있음 | 운영 적용 완료 |
| 3 | 높음 | 로그인하지 않아도 학생을 등록할 수 있음 | 운영 적용 완료 |
| 4 | 중간 | 정답 CSV가 저장소와 사이트에 공개됨 | 저장소와 사이트에서 제외 완료 |
| 5 | 낮음 | 성취도 링크 만료 없음, 내부용 함수 공개, 외부 라이브러리 버전 미고정 | 내부용 함수만 막음 |

### 1. 관리자 검사가 빠진 함수

운영 Supabase는 누구나 회원가입할 수 있는 설정이고(이메일 인증은 필요), 일부 관리자 함수는 `authenticated` 역할에 열려 있으면서 `assert_admin()` 검사가 없었다. 따라서 임의의 가입자가 다음을 할 수 있었다.

- 학생 이름, 학생코드, 성적 조회
- 학생코드로 시험 이력과 성취도 조회
- 성취도 링크 발급·재발급. 재발급하면 기존 링크가 끊긴다.
- 강좌 생성

임시 DB에서 검사가 없었던 함수는 15개다.

| 구분 | 함수 |
| --- | --- |
| 교사용 | `teacher_list_students_for_assignment`, `teacher_search_test_sets`, `teacher_get_test_set_overview`, `teacher_list_source_categories`, `teacher_list_courses`, `teacher_list_course_catalog`, `teacher_get_next_course_no`, `teacher_create_course` |
| 학생코드 조회 | `get_student_stats_by_code`, `get_student_achievement_by_code`, `get_student_achievement_courses_by_code`, `get_student_assignment_history_by_code`, `get_student_major_unit_achievement_by_code` |
| 성취도 링크 | `get_or_create_student_public_token`, `revoke_and_reissue_student_public_token` |

`teacher_create_course`와 `teacher_get_next_course_no`는 [assert_admin_gate_write_rpcs.sql](../db/assert_admin_gate_write_rpcs.sql)에서 검사를 넣었지만, 이후 버전인 [courses_v3.sql](../db/courses_v3.sql)이 검사 없이 다시 만들었다. 그래서 다른 함수도 최신 원본에 검사를 넣었다.

학생 전화번호와 주소를 다루는 함수에는 이미 검사가 있었다.

운영 점검에서 저장소에 없는 옛 함수 `public.get_student_stats_by_code`도 발견했다. 로그인 없이 학생코드로 누적 문항 수와 평균 정답률을 볼 수 있었다. 현재 화면과 토큰 함수는 `auto_grading` 쪽만 쓰므로 `public` 쪽 실행 권한을 회수하고 보완 SQL에도 추가했다.

### 2. 시험 ID를 이용한 대리 응시

`start_attempt_by_test_set`은 로그인 없이 시험 ID와 학생코드만 받아 응시를 시작했다. `start_attempt`가 브라우저에 `test_set_id`를 돌려주므로, 정상 응시한 학생도 시험 ID를 알 수 있다.

현재 학생에게 보내는 링크는 학생마다 다른 `assignment_id`를 쓰고, `start_attempt`를 호출한다. 운영에 옛 방식으로 만들어진 응시 기록은 0건이다.

### 3. 비로그인 학생 등록

`create_student`가 `anon`에 열려 있었다. 구글 시트 등록용([student_regist.js](../frontend/student_regist.js))이며, 운영자가 사용한 적이 없다고 확인했다. 관리자 등록 화면은 `teacher_register_student_with_course`를 쓴다.

### 4. 정답 CSV 공개

`csv/`의 추적 파일 중 6개(시험 5개, `sample_test.csv`)에 `answer_key` 열이 있고, 사이트 주소로도 내려받을 수 있었다. 6개를 저장소 추적에서 빼고 `.gitignore`에 `csv/*.csv`를 추가했다. 단원정리 CSV는 예외로 계속 올릴 수 있다. 작업 PC의 파일은 그대로이며, 과거 커밋에는 정답이 남는다.

저장소를 비공개로 바꾸면 무료 요금제에서는 GitHub Pages가 중단되므로 공개 상태를 유지한다. 화면 코드는 원래 브라우저에 공개되고 데이터는 DB 권한으로 지키므로, 저장소 공개 자체보다 정답 파일이 문제다. 저장소와 커밋 이력에서 비밀 키나 학생 개인정보는 발견되지 않았다.

### 5. 위험도가 낮은 항목

- 성취도 링크는 만료되지 않는다. 토큰은 무작위 UUID라 추측하기 어렵지만, 유출되면 재발급하기 전까지 유효하다.
- 내부용 `refresh_attempt_summary`, `get_latest_attempt_meta`가 `anon`에 열려 있었다.
- `supabase-js`를 CDN에서 `@2`로만 지정해 세부 버전이 자동으로 바뀐다.

### 문제가 없었던 부분

- 운영에서 비로그인 상태로 확인한 테이블과 뷰는 0건 또는 401을 반환했다.
- 운영에서 확인한 교사용 조회, 학생코드 조회, 링크 발급 함수는 비로그인 호출을 거부했다.
- 점수 저장, 삭제, 시험 발행 함수에는 관리자 검사가 있다.
- 관리자 화면에서 저장형 XSS를 찾지 못했다.

## 작업 내용

### 권한 보완 SQL

`security_admin_gate.sql`은 저장소의 함수 정의로 덮어쓰지 않고, DB에 설치된 함수 본문에 검사만 추가한다.

| 대상 | 변경 |
| --- | --- |
| `teacher_*`, `upsert_curriculum_unit*`, `create_test_set_from_json`, 성취도 링크 발급·재발급 | 검사가 없으면 `assert_admin()` 추가, `PUBLIC`·`anon` 실행 권한 회수 |
| `get_student_*_by_code` | 로그인 사용자가 호출할 때만 관리자 검사, `PUBLIC`·`anon` 실행 권한 회수 |
| `create_student`, `start_attempt_by_test_set`, `refresh_attempt_summary`, `get_latest_attempt_meta`, `public.get_student_*_by_code` | `PUBLIC`·`anon`·`authenticated` 실행 권한 회수 |

- **학생코드 조회 함수의 조건부 검사:** 성취도 링크 함수가 비로그인 요청에서 이 함수들을 내부 호출한다. 항상 검사하면 학부모 링크가 끊긴다.
- **트랜잭션:** 전체가 한 트랜잭션이라 하나라도 실패하면 모두 취소된다.
- **본문 재검증 생략:** `check_function_bodies = off`를 쓴다. 쓰지 않는 옛 함수가 없는 열을 참조해도 보안 수정이 막히지 않게 하기 위해서다.

### 원본 SQL

원본을 다시 실행해도 검사가 사라지지 않도록, 1번 함수 15개의 최신 정의가 있는 파일 12개에 같은 검사를 넣었다. 새로 만들 때 `PUBLIC` 실행 권한이 남을 수 있던 교사용 함수에는 권한 회수도 추가했다. 대체된 옛 버전(`courses.sql`, `courses_v2.sql`, 옛 `teacher_list_students_for_assignment.sql`)은 고치지 않았으므로 다시 실행하지 않는다.

### 화면

| 대상 | 변경 | 이유 |
| --- | --- | --- |
| [student-achievement-v2.html](../frontend/student-achievement-v2.html) | 브라우저에 저장된 로그인을 쓰지 않고 항상 비로그인으로 조회 | 관리자가 아닌 계정이 로그인된 브라우저에서는 새 검사 때문에 링크 조회가 실패할 수 있음 |
| 저장소의 HTML 14개 | `<meta name="robots" content="noindex" />` 추가 | 검색 결과에서 제외 |

`robots.txt`로 크롤링을 막지는 않았다. 막으면 검색 엔진이 `noindex`를 읽지 못하고, 카카오톡 링크 미리보기에도 영향을 줄 수 있다.

테이블, 데이터, 점수 계산, 반환 형식은 바꾸지 않았다.

## 검증

임시 PostgreSQL 17에 저장소의 SQL을 설치해 시험했다. 시험 후 임시 DB는 삭제했다.

| 확인 | 적용 전 | 적용 후 |
| --- | --- | --- |
| 일반 가입자의 관리자 함수 16개 호출 | 15개 성공, 1개 거부 | 모두 거부 |
| 관리자의 같은 함수 호출 | 성공 | 성공 |
| `create_student` 비로그인 호출 | 성공 | 거부 |
| `start_attempt_by_test_set`, `refresh_attempt_summary` API 호출 | 함수가 실행됨 | 거부 |
| 비로그인 응시: 시작, 1차, 2차 제출 | 적용 후에만 확인 | 정상 |
| 비로그인 성취도 링크: 이름, 통계, 이력, 강좌 | 적용 후에만 확인 | 정상 |
| SQL 재실행 | - | 추가 변경 없음 |

원본 SQL과 화면을 고친 뒤 다음을 추가로 확인했다.

| 확인 | 결과 |
| --- | --- |
| 수정한 원본만으로 만든 임시 DB에서 관리자 함수 16개 호출 | 비로그인·일반 가입자 거부, 관리자 성공 |
| 수정한 원본과 `이전 원본 + 보완 SQL`의 관리자·조회 함수 본문 비교 | 같음(공백 차이 제외) |
| 수정한 원본 위에 보완 SQL 실행 | 추가되는 검사 없음 |
| 저장된 로그인이 있는 Edge에서 성취도 페이지 열기(가상 데이터) | 모든 조회가 비로그인으로 나가고, 저장된 로그인은 유지됨 |

### 운영 적용 결과

| 점검 항목 | 결과 |
| --- | --- |
| 1·2번 검사 없는 함수, 비로그인 공개 함수 | 첫 적용 후 `public.get_student_stats_by_code` 1개가 남음. 권한 회수 후 비로그인 호출이 거부되는 것을 확인했고, 다시 점검한 결과 0 |
| 3·4번 RLS 없는 테이블, 공개된 뷰 | 0 |
| 5번 RLS 정책 | 학생 테이블은 `anon` 차단, 단원표는 로그인 사용자 읽기 허용 |
| 6번 시험 ID 방식 응시 기록 | 0 |
| 7번 관리자가 아닌 계정 | 외부인 계정 없음(운영자 확인) |

### 배포 후 확인

| 확인 | 결과 |
| --- | --- |
| 정답 CSV 6개의 사이트 주소 | 모두 404 |
| 사이트에 배포되는 HTML 13개 | 모두 200, `noindex` 포함. `_archive`의 옛 화면은 배포되지 않음 |
| 관리자 화면: 학생 목록, 학생별 성취도, 시험 검색, 강좌 목록 | 정상(운영자 확인) |
| 응시 링크 2차 제출까지, 성취도 링크 | 정상(운영자 확인) |

### 확인하지 못한 것

- 적용 후 학생 등록과 단원표 업로드의 실제 동작. 다음에 사용할 때 확인한다.
- 운영에서 일반 가입자 계정으로 1번 문제를 재현하는 것. 1번은 함수 코드, 권한, 가입 설정을 근거로 판단했다.
- 적용 전 운영에서 `create_student`가 실제로 호출되는지. 12-23 점검의 권한 기록과 `public` 스키마 노출 여부로 판단했다.

운영 점검은 빈 값이나 존재하지 않는 값으로만 했으며 학생 데이터를 읽지 않았다.

## 적용 절차

다른 DB에 적용하거나 다시 실행할 때도 같은 순서를 따른다.

1. Supabase SQL Editor에서 `security_admin_gate.sql` 전체를 실행한다.
2. `audit_security_admin_gate.sql`을 실행해 1~4번 항목의 `count`가 모두 0인지 확인한다.
3. 5~7번 항목을 검토한다.
   - 5번: RLS 정책 목록
   - 6번: 시험 ID 방식으로 만들어진 응시 기록 수
   - 7번: 관리자가 아닌 가입 계정 수
4. 관리자 화면에서 학생 목록, 학생별 성취도, 시험 검색, 강좌 목록, 학생 등록, 단원표 업로드를 확인한다.
5. 테스트용 응시 링크로 1·2차 제출을 끝까지 해 본다.
6. 성취도 링크를 비로그인 상태와 관리자 로그인 상태에서 각각 열어 본다.

**재실행 규칙** 최신 원본에는 검사를 넣었지만 `create_student.sql`, `start_attempt_by_test_set.sql`처럼 공개 권한을 다시 주는 파일은 남아 있다. `db/`의 함수 SQL을 다시 실행한 뒤에는 `security_admin_gate.sql`을 다시 실행하고 점검 SQL로 확인한다.

## 리뷰할 때 참고할 점

- 새 관리자 함수는 `teacher_` 접두어를 쓰고 본문 첫 부분에서 `assert_admin()`을 호출한다. 접두어가 다르면 이 SQL의 자동 처리 대상에서 빠진다.
- 검사 여부는 함수 본문의 문자열 패턴으로 판단한다. 다른 방식으로 권한을 검사하는 함수는 점검 SQL의 1번 항목에 나올 수 있다.
- 응시 화면 [student-answer-omr-v4.html](../frontend/student-answer-omr-v4.html)에는 `test_set_id` 링크 처리 코드가 남아 있다. 이런 링크로는 이제 응시를 시작할 수 없다.
- 단원 시드 `curriculum_units_seed_m3_2022.sql`은 SQL Editor에서 관리자 검사에 막힌다. 2026-09에 넣은 검사 때문이며 이번 변경의 영향이 아니다.
- 운영에서 꺼 둔 오답노트 OMR 브리지는 성취도 링크 발급 함수를 내부에서 부른다. 다시 쓰려면 새 관리자 검사에 맞춰 고쳐야 한다.

## 남은 작업

- [x] 점검 SQL을 다시 실행해 1~4번이 0인지 확인
- [x] 관리자 화면, 응시 링크, 성취도 링크 확인
- [x] 푸시 후 사이트에서 정답 CSV가 404를 반환하는지 확인

아래는 이번 보안 보완과 별개인 선택 사항이다.

- [ ] 신규 회원가입을 끌지 결정. 같은 Supabase 프로젝트와 로그인 계정을 쓰는 다른 앱이 1개 있다. 그 앱에 새 사용자를 받을 계획이 없으면 끌 수 있다. 기존 계정은 계속 로그인된다.
- [ ] `supabase-js` 버전 고정 검토
