# 관리자 권한 보완 SQL 코드 리뷰

2026-12-30 · 검토 대상은 [보안 점검 작업일지](2026-12-30-security-review-worklog.md), [권한 보완 SQL](../db/security_admin_gate.sql), [적용 전후 점검 SQL](../db/audit_security_admin_gate.sql), 관련 화면과 실제 GitHub Pages 배포다.

> 운영 적용을 확인한 뒤 공개 저장소에 반영한다. 이 문서는 권한 취약점과 관련 구현을 설명한다.

관리자 RPC에 권한 검사를 추가하고 미사용 RPC 실행 권한을 회수하는 방향은 타당하다. 운영 적용 판단에는 일반 로그인 상태의 성취도 링크, 구형 시험 링크 사용 여부, 현재 응시 링크의 제출 완료까지 포함해야 한다. 아래 판단은 정적 코드 리뷰와 공개 HTTP 응답을 근거로 한다. 운영 DB 적용 여부와 실제 함수 권한은 미확인이다.

## 적용 시 영향과 보완 사항

### 1. 중요 · 일반 로그인 상태에서 성취도 링크가 실패할 수 있음

성취도 페이지와 관리자 페이지는 같은 Supabase 프로젝트를 사용하고 브라우저의 기본 세션 저장 방식을 사용한다. 일반 계정 세션이 같은 도메인에 남아 있으면, 토큰이 유효하더라도 성취도 토큰 함수가 내부에서 호출하는 학생코드 조회 함수에서 관리자 검사에 걸릴 수 있다. 이 경우 강좌·성취도 조회가 실패한다. 작업일지의 임시 DB 검증은 비로그인 링크를 확인했다.

토큰을 검증한 뒤 호출하는 내부 조회와 관리자 전용 학생코드 조회를 DB에서 분리하는 것이 가장 확실하다. 테스트용 성취도 링크로 비로그인, 일반 로그인, 관리자 로그인 상태를 각각 확인한다.

근거 [성취도 클라이언트 설정](../frontend/student-achievement-v2.html#L313) · [토큰 검증 및 내부 조회](../db/course_enrollment_achievement_stage6_part2a_course_achievement.sql#L773) · [조건부 관리자 검사](../db/security_admin_gate.sql#L69)

### 2. 중요 · 후속 배포에서 관리자 검사가 사라질 수 있음

시험 검색 SQL과 성취도 이력 정렬 SQL은 대상 함수를 관리자 검사 없이 다시 정의한다. 권한 보완 SQL 적용 후 이 원본을 다시 실행하면 함수 본문에 삽입한 검사가 사라진다. 작업일지에 나온 강좌 함수 재정의에도 같은 문제가 있다.

최신 함수 원본에 관리자 검사와 필요한 실행 권한을 반영하고, 해당 함수가 배포될 때 관리자 호출 성공과 일반 계정 호출 거부를 함께 검증한다.

근거 [시험 검색 함수](../db/teacher_search_test_sets.sql#L1) · [성취도 이력 조회 함수](../db/course_enrollment_achievement_stage7_part5_history_order_by_assigned_at.sql#L271) · [작업일지의 강좌 함수 이력](2026-12-30-security-review-worklog.md#L41)

### 3. 주의 · 구형 시험 링크와 직접 SQL로 실행하는 시드에 영향

- `test_set_id` 방식의 기존 시험 링크는 적용 후 응시 시작이 거부된다. 아직 유효한 구형 링크가 있다면 현재 관리자 화면에서 발급하는 `assignment_id` 링크로 교체한다. 현재 방식은 테스트용 링크에서 응시 시작과 1·2차 제출 완료를 확인한다.
- 중3 단원 시드는 SQL Editor에서 단원 등록 RPC를 직접 호출한다. 관리자 검사가 있는 상태에서 이 시드를 실행하면 관리자 JWT가 없어 거부된다. 관리자 화면에서 로그인해 실행하는 CSV 업로드는 관리자 JWT를 사용한다. 직접 시드를 재실행하는 운영 작업이 있다면 별도로 확인한다.
- 시트 등록용 `create_student` 실행 권한도 회수한다. 작업일지에는 이 경로를 사용한 적이 없다고 기록돼 있다. 현행 관리자 등록 화면은 별도 RPC를 사용한다.

근거 [응시 함수 선택](../frontend/student-answer-omr-v4.html#L1339) · [중3 단원 시드](../db/curriculum_units_seed_m3_2022.sql#L21) · [SQL Editor에서 시드를 실행할 때의 조건](../db/assert_admin_gate_write_rpcs.sql#L22) · [학생 등록 경로](2026-12-30-security-review-worklog.md#L51)

### 4. 주의 · 감사 SQL 결과와 화면 동작을 함께 확인해야 함

감사 SQL은 함수 본문의 문자열과 DB 권한을 검사한다. 적용 후 1~4번 항목의 건수를 확인하고, 아래 동작은 테스트용 계정과 데이터로 별도 검증한다.

- 관리자는 학생 목록·시험 검색·강좌 목록을 열고, 학생 등록과 단원표 업로드를 할 수 있다.
- 일반 계정은 관리자 RPC와 학생코드 직접 조회를 사용할 수 없다.
- 비로그인 학생은 현재 배정 링크에서 응시를 시작해 1·2차 제출을 완료할 수 있다.
- 유효한 성취도 링크는 비로그인·일반 로그인·관리자 로그인 상태에서 강좌와 성취도가 표시된다.

근거 [감사 SQL 판정 기준](../db/audit_security_admin_gate.sql#L11) · [작업일지의 적용 절차](2026-12-30-security-review-worklog.md#L113)

## 검색과 AI 노출

**현재 배포를 유지하면서 검색 노출을 줄일 수 있다.** 기존 GitHub Pages 주소는 `grade.brscience.kr`로 이동한다. 검토 시점에 운영 도메인의 `/robots.txt`는 HTTP `404`였고, 관리자·응시·성취도 페이지에서 `noindex` 메타 태그와 `X-Robots-Tag` 헤더를 찾지 못했다.

- **검색 결과 제외** · 공개 HTML에 `<meta name="robots" content="noindex">`를 추가한다. Google·Bing·네이버가 이 설정을 읽을 수 있도록 해당 페이지의 크롤링을 `robots.txt`로 먼저 차단하지 않는다. [Google](https://developers.google.com/search/docs/crawling-indexing/block-indexing) · [Bing](https://www.bing.com/webmasters/help/?topicid=37c07477) · [네이버](https://searchadvisor.naver.com/guide/markup-structure)
- **AI 수집 제한** · 운영 도메인 루트의 `robots.txt`에서 `OAI-SearchBot`은 ChatGPT 검색용, `GPTBot`은 학습용 수집 규칙으로 각각 설정할 수 있다. 직접 링크를 여는 요청이나 규칙을 따르지 않는 수집기는 여전히 공개 URL에 접근할 수 있다. [OpenAI 크롤러 안내](https://developers.openai.com/api/docs/bots) · [robots.txt 파일 위치](https://developers.google.com/crawling/docs/robots-txt/create-robots-txt)
- **관리자 화면 접근 제한** · 관리자 화면에 실제 접근 제한이 필요하면 서버에서 인증하는 경로로 분리한다. 현재 저장소는 개인 계정 소유의 공개 저장소다. GitHub Pages의 비공개 게시에는 GitHub Enterprise Cloud 조직과 해당 조직 소유의 비공개 또는 내부 프로젝트 저장소가 필요하다. 관리자 경로만 분리하면 학생 응시와 학부모 성취도 링크는 현재 방식으로 제공할 수 있다. [GitHub Pages 비공개 게시 조건](https://docs.github.com/en/enterprise-cloud@latest/pages/getting-started-with-github-pages/about-privately-published-github-pages-sites)

### 정답 CSV 공개

작업일지에 나온 정답 열이 있는 CSV 6개는 운영 도메인에서 모두 HTTP `200`을 반환했다. 검색 설정과 별개로 운영 배포에서 이 파일들을 제외하고, 공개 저장소의 과거 커밋에 남은 사본도 함께 검토한다. [정답 CSV 작업일지](2026-12-30-security-review-worklog.md#L55)
