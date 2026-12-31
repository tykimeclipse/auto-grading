-- ============================================================================
-- audit_security_admin_gate.sql
--
-- security_admin_gate.sql 적용 전후의 공개 범위를 점검한다. SELECT만 수행한다.
-- 학생 이름이나 이메일은 출력하지 않는다.
--
-- 통과 조건: 1_unguarded_functions, 2_unexpected_anon_functions,
--   3_tables_without_rls, 4_readable_views의 count가 모두 0.
-- 5~7은 사람이 읽고 판단하는 정보다.
-- ============================================================================
with fn as (
  select
    p.oid::regprocedure::text as signature,
    p.proname,
    has_function_privilege('anon', p.oid, 'execute') as anon_ok,
    has_function_privilege('authenticated', p.oid, 'execute') as auth_ok,
    p.prosrc ~* '(^|\n)[ \t]*(perform|select)\s+auto_grading\.assert_admin\(\)|:=\s*auto_grading\._student_admin_id\(\)' as guarded,
    p.proname like '%\_by\_token'
      or p.proname in (
        'get_student_by_public_token',
        'start_attempt', 'submit_round1', 'submit_round2'
      ) as public_by_design
  from pg_proc p
  join pg_namespace n on n.oid = p.pronamespace
  where n.nspname in ('auto_grading', 'public')
    and p.prokind = 'f'
    and p.prosecdef
    and p.prorettype <> 'trigger'::regtype
    and p.proname <> 'assert_admin'
),
rel as (
  select c.oid, c.relname, c.relkind, c.relrowsecurity,
    has_table_privilege('anon', c.oid, 'select,insert,update,delete')
      or has_table_privilege('authenticated', c.oid, 'select,insert,update,delete') as api_ok
  from pg_class c
  join pg_namespace n on n.oid = c.relnamespace
  where n.nspname = 'auto_grading' and c.relkind in ('r', 'p', 'v', 'm')
),
result(section, count, details) as (
  select '1_unguarded_functions', count(*), jsonb_agg(signature order by signature)
  from fn where (anon_ok or auth_ok) and not guarded and not public_by_design
  union all
  select '2_unexpected_anon_functions', count(*), jsonb_agg(signature order by signature)
  from fn where anon_ok and not public_by_design
  union all
  select '3_tables_without_rls', count(*), jsonb_agg(relname order by relname)
  from rel where relkind in ('r', 'p') and not relrowsecurity and api_ok
  union all
  select '4_readable_views', count(*), jsonb_agg(relname order by relname)
  from rel where relkind in ('v', 'm') and api_ok
  union all
  select '5_rls_policies', count(*), jsonb_agg(jsonb_build_object(
      'table', tablename, 'policy', policyname, 'roles', roles,
      'cmd', cmd, 'using', qual, 'check', with_check) order by tablename, policyname)
  from pg_policies where schemaname = 'auto_grading'
  union all
  select '6_test_set_link_assignments', count(*),
    jsonb_build_array(jsonb_build_object('last_created_at', max(created_at)))
  from auto_grading.assignments where assigned_by = 'self_service'
  union all
  select '7_non_admin_accounts', count(*),
    jsonb_build_array(jsonb_build_object('last_created_at', max(created_at)))
  from auth.users where lower(coalesce(email, '')) <> 'tykimeclipse@gmail.com'
)
select section, count, coalesce(details, '[]'::jsonb) as details
from result
order by section;
