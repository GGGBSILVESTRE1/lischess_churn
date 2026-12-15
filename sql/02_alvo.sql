-- corte alvo para o churn, teste inicial com 30 dias antes e depois do corte
-- para cada jogador, se ele jogou alguma partida nos 30 dias antes do corte e não jogou nenhuma nos
-- 30 dias depois do corte, então ele é considerado churned (1), caso contrário (0)

CREATE OR REPLACE TABLE alvo AS
WITH cortes AS (
    SELECT * FROM (VALUES
        (TIMESTAMP '2024-02-01'), (TIMESTAMP '2024-03-01'), (TIMESTAMP '2024-04-01'),
        (TIMESTAMP '2024-05-01'), (TIMESTAMP '2024-06-01')
    ) t(corte)
)
SELECT c.corte,
       pg.player,
       (count(*) FILTER (WHERE pg.played_at >= c.corte) = 0)::INT AS churn
FROM cortes c
JOIN player_games pg                       -- cada partida cai na janela de 60 dias de cada corte
  ON pg.played_at >= c.corte - INTERVAL 30 DAY
 AND pg.played_at <  c.corte + INTERVAL 30 DAY
GROUP BY c.corte, pg.player
HAVING count(*) FILTER (WHERE pg.played_at < c.corte) > 0;  -- só quem estava ativo antes