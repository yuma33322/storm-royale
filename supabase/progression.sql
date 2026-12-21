-- STORM ROYALE progression system
-- Run this file once in Supabase SQL Editor.
-- Server-side access uses the existing SUPABASE_SERVICE_ROLE_KEY.

create table if not exists public.sr_player_progress (
  player_id text primary key references public.sr_players(id) on delete cascade,
  xp bigint not null default 0 check (xp >= 0),
  level integer not null default 1 check (level >= 1),
  coins bigint not null default 0 check (coins >= 0),
  total_kills bigint not null default 0 check (total_kills >= 0),
  matches_played integer not null default 0 check (matches_played >= 0),
  wins integer not null default 0 check (wins >= 0),
  current_streak integer not null default 0 check (current_streak >= 0),
  best_streak integer not null default 0 check (best_streak >= 0),
  updated_at timestamptz not null default now()
);

create table if not exists public.sr_match_rewards (
  player_id text not null references public.sr_players(id) on delete cascade,
  match_id text not null,
  kills integer not null check (kills >= 0 and kills <= 47),
  placement integer not null check (placement >= 1 and placement <= 48),
  won boolean not null default false,
  xp_awarded integer not null default 0,
  coins_awarded integer not null default 0,
  levels_gained integer not null default 0,
  created_at timestamptz not null default now(),
  primary key (player_id, match_id)
);

alter table public.sr_player_progress enable row level security;
alter table public.sr_match_rewards enable row level security;

create or replace function public.sr_apply_match_result(
  p_player_id text,
  p_match_id text,
  p_kills integer,
  p_placement integer,
  p_won boolean
)
returns jsonb
language plpgsql
security definer
set search_path = public, pg_temp
as $function$
declare
  v_progress public.sr_player_progress%rowtype;
  v_existing public.sr_match_rewards%rowtype;
  v_placement_xp integer;
  v_next_streak integer;
  v_xp_awarded integer;
  v_new_xp bigint;
  v_new_level integer;
  v_levels_gained integer;
  v_coins_awarded integer;
begin
  if p_player_id is null or length(p_player_id) < 1 then
    raise exception 'invalid player';
  end if;
  if p_match_id is null or length(p_match_id) < 8 or length(p_match_id) > 80 then
    raise exception 'invalid match id';
  end if;
  if p_kills is null or p_kills < 0 or p_kills > 47 then
    raise exception 'invalid kills';
  end if;
  if p_placement is null or p_placement < 1 or p_placement > 48 then
    raise exception 'invalid placement';
  end if;
  if p_won is null or (p_won and p_placement <> 1) or (not p_won and p_placement = 1) then
    raise exception 'invalid win placement';
  end if;

  insert into public.sr_player_progress (player_id)
  values (p_player_id)
  on conflict (player_id) do nothing;

  select *
    into v_progress
    from public.sr_player_progress
   where player_id = p_player_id
   for update;

  select *
    into v_existing
    from public.sr_match_rewards
   where player_id = p_player_id
     and match_id = p_match_id;

  if found then
    return jsonb_build_object(
      'duplicate', true,
      'profile', to_jsonb(v_progress),
      'reward', jsonb_build_object(
        'xp_awarded', v_existing.xp_awarded,
        'coins_awarded', v_existing.coins_awarded,
        'levels_gained', v_existing.levels_gained
      )
    );
  end if;

  v_placement_xp := case
    when p_placement = 1 then 150
    when p_placement <= 3 then 100
    when p_placement <= 5 then 75
    when p_placement <= 10 then 50
    when p_placement <= 25 then 25
    else 10
  end;

  v_next_streak := case
    when p_won then v_progress.current_streak + 1
    else 0
  end;

  -- 20 XP for completing a match, 25 per kill, placement XP,
  -- 50 bonus XP for a win, and 20 XP per consecutive win (max 100).
  v_xp_awarded := 20
    + (p_kills * 25)
    + v_placement_xp
    + case when p_won then 50 else 0 end
    + (least(v_next_streak, 5) * 20);

  v_new_xp := v_progress.xp + v_xp_awarded;
  -- One level for every 500 total XP. Level 1 starts at 0 XP.
  v_new_level := (v_new_xp / 500)::integer + 1;
  v_levels_gained := greatest(0, v_new_level - v_progress.level);
  -- Each level gained awards 100 coins.
  v_coins_awarded := v_levels_gained * 100;

  insert into public.sr_match_rewards (
    player_id, match_id, kills, placement, won,
    xp_awarded, coins_awarded, levels_gained
  ) values (
    p_player_id, p_match_id, p_kills, p_placement, p_won,
    v_xp_awarded, v_coins_awarded, v_levels_gained
  );

  update public.sr_player_progress
     set xp = v_new_xp,
         level = v_new_level,
         coins = coins + v_coins_awarded,
         total_kills = total_kills + p_kills,
         matches_played = matches_played + 1,
         wins = wins + case when p_won then 1 else 0 end,
         current_streak = v_next_streak,
         best_streak = greatest(best_streak, v_next_streak),
         updated_at = now()
   where player_id = p_player_id
   returning * into v_progress;

  return jsonb_build_object(
    'duplicate', false,
    'profile', to_jsonb(v_progress),
    'reward', jsonb_build_object(
      'xp_awarded', v_xp_awarded,
      'coins_awarded', v_coins_awarded,
      'levels_gained', v_levels_gained
    )
  );
end;
$function$;

revoke all on function public.sr_apply_match_result(text, text, integer, integer, boolean) from public;
revoke all on function public.sr_apply_match_result(text, text, integer, integer, boolean) from anon, authenticated;
grant execute on function public.sr_apply_match_result(text, text, integer, integer, boolean) to service_role;

notify pgrst, 'reload schema';
