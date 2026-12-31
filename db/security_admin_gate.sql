-- ============================================================================
-- security_admin_gate.sql
--
-- 관리자 함수의 권한 검사 누락을 보완하고, 쓰지 않는 공개 함수를 닫는다.
--
-- 하는 일:
--   1. teacher_* 등 관리자 함수에 assert_admin()이 없으면 넣는다.
--   2. 학생코드 조회 함수(get_student_*_by_code)를 로그인 사용자가 직접 부르면
--      관리자인지 검사한다. 성취도 링크(토큰)로 내부 호출될 때는 그대로 동작한다.
--   3. 쓰지 않는 공개 함수의 API 실행 권한을 회수한다.
--        create_student             구글 시트 등록용(미사용)
--        start_attempt_by_test_set  시험 ID + 학생코드 응시(미사용)
--        refresh_attempt_summary, get_latest_attempt_meta  내부 전용
--        public.get_student_*_by_code  저장소에 없는 옛 함수(미사용)
--
-- 바꾸지 않는 것: 테이블, 데이터, 점수 계산, 반환 형식, 학생 응시 링크
--   (assignment_id), 성취도 링크(token).
--
-- 방식: 저장소가 아니라 운영에 설치된 함수 본문에 검사만 추가한다.
--   전부 한 트랜잭션이며, 하나라도 실패하면 모두 취소된다.
--
-- 재실행 규칙: 여러 번 실행해도 된다. db/의 함수 파일을 다시 실행하면 검사와
--   권한 회수가 되돌아갈 수 있으므로, 그 뒤에 이 파일을 항상 다시 실행한다.
--
-- 확인: audit_security_admin_gate.sql
-- ============================================================================

begin;

-- 본문은 이미 설치된 것을 그대로 쓰므로 재검증하지 않는다. 쓰지 않는 옛 함수가
-- 없는 열을 참조하더라도 나머지 보안 수정이 막히지 않게 한다.
set local check_function_bodies = off;

do $gate$
declare
  r         record;
  v_src     text;
  v_def     text;
  v_check   text;
  -- 주석이 아닌 실제 호출만 검사로 인정한다.
  c_has_check constant text :=
    '(^|\n)[ \t]*(perform|select)\s+auto_grading\.assert_admin\(\)|:=\s*auto_grading\._student_admin_id\(\)';
begin
  if to_regprocedure('auto_grading.assert_admin()') is null then
    raise exception 'assert_admin()이 없습니다. db/assert_admin.sql을 먼저 실행하세요.';
  end if;

  for r in
    select p.oid, p.proname, p.prosrc, l.lanname,
           p.oid::regprocedure as signature,
           p.proname like 'get\_student\_%\_by\_code' as by_code
    from pg_proc p
    join pg_namespace n on n.oid = p.pronamespace
    join pg_language l on l.oid = p.prolang
    where n.nspname = 'auto_grading'
      and p.prokind = 'f'
      and p.prorettype <> 'trigger'::regtype
      and (
        p.proname like 'teacher\_%'
        or p.proname like 'upsert\_curriculum\_unit%'
        or p.proname like 'get\_student\_%\_by\_code'
        or p.proname in (
          'create_test_set_from_json',
          'get_or_create_student_public_token',
          'revoke_and_reissue_student_public_token'
        )
      )
    order by p.proname
  loop
    if r.prosrc !~* c_has_check then
      -- 토큰 함수는 비로그인(anon) 요청에서 by_code 함수를 내부 호출한다.
      -- anon의 직접 호출은 아래 권한 회수로 막고, 여기서는 로그인 사용자를 검사한다.
      v_check := case when r.by_code then
        E'  if current_setting(''role'', true) = ''authenticated'' then\n'
        || E'    perform auto_grading.assert_admin();\n  end if;\n'
      else
        E'  perform auto_grading.assert_admin();\n'
      end;

      if r.lanname = 'plpgsql' then
        v_src := regexp_replace(
          r.prosrc, '^([ \t]*begin)[ \t\r]*$', E'\\1\n' || v_check, 'in'
        );
      elsif r.lanname = 'sql' and not r.by_code then
        v_src := E'\n  select auto_grading.assert_admin();\n' || r.prosrc;
      else
        raise exception '검사를 넣을 수 없는 함수: % (%)', r.signature, r.lanname;
      end if;

      if v_src !~* c_has_check then
        raise exception '검사 추가 실패: %', r.signature;
      end if;

      v_def := pg_get_functiondef(r.oid);
      if position(r.prosrc in v_def) = 0 then
        raise exception '함수 본문을 찾지 못함: %', r.signature;
      end if;
      execute replace(v_def, r.prosrc, v_src);
      raise notice '관리자 검사 추가: %', r.signature;
    end if;

    execute format('revoke execute on function %s from public, anon', r.signature);
  end loop;

  for r in
    select p.oid::regprocedure as signature
    from pg_proc p
    join pg_namespace n on n.oid = p.pronamespace
    where n.nspname in ('auto_grading', 'public')
      and p.prokind = 'f'
      and (
        p.proname in (
          'create_student', 'start_attempt_by_test_set',
          'refresh_attempt_summary', 'get_latest_attempt_meta'
        )
        -- 화면과 토큰 함수는 auto_grading 쪽만 쓴다.
        or (n.nspname = 'public' and p.proname like 'get\_student\_%\_by\_code')
      )
  loop
    execute format(
      'revoke execute on function %s from public, anon, authenticated', r.signature
    );
    raise notice '공개 실행 권한 회수: %', r.signature;
  end loop;
end;
$gate$;

notify pgrst, 'reload schema';

commit;
