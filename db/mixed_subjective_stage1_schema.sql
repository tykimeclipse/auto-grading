-- 혼합 시험지 1단계의 기존 DB 마이그레이션.
-- 운영에서는 이 스키마를 적용한 뒤 진행 중인 자동 응시의 분모를 점검한다.
-- 점검을 통과하면 2단계 응시·채점 RPC와 학생 화면, 3단계 성취도 이력을 적용한다.
-- 두 단계 확인을 마친 뒤 새 등록 RPC와 CSV 업로드 화면을 운영에 열어 혼합 등록을 허용한다.

begin;

alter table auto_grading.test_items
  add column if not exists item_type text not null default 'objective';

alter table auto_grading.test_items
  drop constraint if exists chk_test_items_item_type,
  drop constraint if exists chk_test_items_item_type_answer_key,
  add constraint chk_test_items_item_type
    check (item_type in ('objective', 'subjective')),
  add constraint chk_test_items_item_type_answer_key
    check ((item_type = 'subjective') = (answer_key_normalized = 's'));

create or replace function auto_grading.is_subjective_answer_key(input_text text)
returns boolean
language sql
immutable
strict
as $$
  select input_text ~ '^[[:space:]]*[Ss][[:space:]]*$';
$$;

create or replace function auto_grading.trg_test_items_protect_attempt_composition()
returns trigger
language plpgsql
security definer
set search_path to 'auto_grading', 'public'
as $$
declare
  v_test_set_id uuid;
begin
  if tg_op = 'UPDATE' and new.item_type is not distinct from old.item_type then
    return new;
  end if;

  v_test_set_id := case when tg_op = 'DELETE' then old.test_set_id else new.test_set_id end;

  -- 응시 시작과 같은 시험지 행을 잠근다. 부모 삭제에 따른 CASCADE는
  -- 부모 행이 이미 보이지 않으므로 개별 문항 삭제와 구분된다.
  perform 1
  from auto_grading.test_sets ts
  where ts.id = v_test_set_id
  for update;

  if found and exists (
    select 1
    from auto_grading.attempts a
    where a.test_set_id = v_test_set_id
  ) then
    raise exception 'TEST_ITEM_COMPOSITION_LOCKED';
  end if;

  if tg_op = 'DELETE' then
    return old;
  end if;
  return new;
end;
$$;

drop trigger if exists trg_test_items_protect_attempt_composition
  on auto_grading.test_items;
create trigger trg_test_items_protect_attempt_composition
before insert or delete or update of item_type
on auto_grading.test_items
for each row
execute function auto_grading.trg_test_items_protect_attempt_composition();

revoke execute on function auto_grading.trg_test_items_protect_attempt_composition()
  from public, anon, authenticated, service_role;

create or replace function auto_grading.set_test_item_answer_key_normalized()
returns trigger
language plpgsql
as $$
begin
  if (new.item_type = 'subjective') is distinct from
     auto_grading.is_subjective_answer_key(new.answer_key_raw) then
    raise exception 'TEST_ITEM_TYPE_ANSWER_KEY_MISMATCH';
  end if;

  if new.item_type = 'subjective' then
    new.answer_key_normalized := 's';
    return new;
  end if;

  new.answer_key_normalized := auto_grading.normalize_answer_key(new.answer_key_raw);
  return new;
end;
$$;

drop trigger if exists trg_test_items_normalize_answer_key on auto_grading.test_items;
create trigger trg_test_items_normalize_answer_key
before insert or update on auto_grading.test_items
for each row
execute function auto_grading.set_test_item_answer_key_normalized();

commit;
