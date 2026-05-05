# Roadmap de backtest Python

Objectif : construire une suite de backtests Python pour valider les strategies de `docs/ARBITRAGE.md` et `docs/LIQUIDATIONS.md` sur l'ecosysteme SOL : `SOLUSDT`, `JUPUSDT`, `PYTHUSDT`, `JTOUSDT`, avec `BTCUSDT` comme controle marche.

La priorite n'est pas de prouver un PnL joli, mais de verifier si chaque edge survit aux couts reels : fees, spread, slippage, funding, latence, profondeur, regimes de liquidation et stabilite out-of-sample.

## 0. Principes de validation

Chaque strategie doit passer par le meme pipeline :

1. Donnees brutes horodatees.
2. Normalisation en schema commun.
3. Features sans lookahead.
4. Signal brut.
5. Filtre d'execution et de regime.
6. Simulation d'ordres avec couts.
7. Metriques nettes.
8. Walk-forward hors echantillon.
9. Analyse par coin, regime et periode.

Regles non negociables :

- Toute feature a `t` doit utiliser uniquement des donnees `<= t`.
- Les entrees/sorties doivent utiliser bid/ask, pas le mid.
- Les couts doivent inclure au minimum spread, fees taker/maker, slippage estime et funding.
- Les resultats doivent etre separes entre PnL brut, couts et PnL net.
- Les liquidations ne sont jamais un signal autonome. Elles servent de filtre, de regime label ou de variable d'interaction.
- Les resultats doivent etre compares a des baselines simples : no hedge, hedge SOL, hedge SOL/BTC, signal sans liquidation, signal avec liquidation.

## 1. Etat actuel du repo

Fichiers deja presents :

- `scripts/bybit_ws_collector.py` : collecte temps reel Bybit pour `trades`, `book_l2`, `ticker`, `liquidations`.
- `scripts/bybit_downloader.py` : telechargement historique Bybit pour klines, funding, open interest et liquidations selon disponibilite API.
- `scripts/backtest_leadlag.py` : premier backtest lead-lag `SOL -> JUP/PYTH/JTO` avec grid 100 ms, beta rolling, couts, latence, hedge SOL et courbe mispricing.
- `docs/ARBITRAGE.md` : description des strategies d'arbitrage/stat arb.
- `docs/LIQUIDATIONS.md` : role des liquidations comme overlay de risque/regime.

Premiere decision technique : conserver Polars comme moteur de donnees principal, parce qu'il est deja utilise dans les scripts et convient aux donnees intraday volumineuses.

## 2. Architecture cible

Structure recommandee :

```text
backtests/
  data/
    raw/
    processed/
    reports/
  docs/
    ARBITRAGE.md
    LIQUIDATIONS.md
  scripts/
    collect_bybit.py
    collect_binance.py
    normalize_data.py
    build_features.py
    run_backtest.py
    report_results.py
  backtest/
    __init__.py
    config.py
    data/
      schemas.py
      loaders.py
      normalizers.py
      joins.py
    features/
      returns.py
      beta.py
      funding.py
      orderbook.py
      liquidations.py
      regimes.py
    execution/
      costs.py
      fills.py
      sizing.py
      portfolio.py
    strategies/
      lead_lag.py
      beta_residual.py
      cross_exchange.py
      funding_spread.py
      basket_rotation.py
    analysis/
      metrics.py
      walk_forward.py
      attribution.py
      plots.py
  tests/
```

Migration progressive :

- Garder les scripts existants fonctionnels.
- Extraire les fonctions communes de `scripts/backtest_leadlag.py` vers `backtest/`.
- Transformer chaque strategie en module reutilisable.
- Garder des scripts CLI simples pour lancer les jobs.

## 3. Phase A - Donnees et schemas

Objectif : obtenir des series propres et comparables entre exchanges, symboles et types de donnees.

### A1. Schema commun des donnees

Creer `backtest/data/schemas.py` avec schemas Polars pour :

- `book_l2`
- `trades`
- `ticker`
- `funding`
- `open_interest`
- `liquidations`
- `klines`
- `exchange_info`

Colonnes minimales :

```text
exchange
market_type          spot | linear_perp
symbol
exchange_ts
recv_ts
ingest_ts
price fields
size fields
side fields
source
```

Livrables :

- Validation de schema a la lecture.
- Conversion explicite des timestamps en millisecondes UTC.
- Normalisation des symboles : `SOLUSDT`, `JUPUSDT`, `PYTHUSDT`, `JTOUSDT`, `BTCUSDT`.

### A2. Donnees Bybit

Standardiser la sortie de :

- `data/raw/bybit/book_l2/...`
- `data/raw/bybit/trades/...`
- `data/raw/bybit/ticker/...`
- `data/raw/bybit/liquidations/...`
- `data/raw/bybit/klines/...`
- `data/raw/bybit/funding/...`
- `data/raw/bybit/open_interest/...`

Verifier :

- trous de donnees par symbole
- doublons `exchange_ts`
- latence `recv_ts - exchange_ts`
- spreads aberrants
- books croises ou vides
- liquidations avec side correctement interprete

Attention importante :

```text
Bybit allLiquidation:
S = Buy  -> long liquide, forced sell pressure selon interpretation du doc local
S = Sell -> short liquide, forced buy pressure selon interpretation du doc local
```

Verifier cette convention contre les payloads reels avant de figer les features.

### A3. Donnees Binance

Ajouter `scripts/collect_binance.py` ou `scripts/binance_downloader.py`.

Donnees necessaires :

- USD-M perp book ticker / depth
- klines 1m
- agg trades
- funding history
- open interest
- liquidation stream ou historique disponible
- exchange info

Contraintes a charger dynamiquement :

- tick size
- lot size
- min notional
- price precision
- quantity precision
- maker/taker fees configurables

Note : le flux liquidation Binance USD-M est censure, car il ne pousse que la plus grosse liquidation par symbole par fenetre. Dans les backtests, le tagger comme `censored=true`.

### A4. Dataset processed

Creer une commande :

```bash
python scripts/normalize_data.py --date 2026-05-04 --exchange bybit
```

Sorties :

```text
data/processed/{date}/{exchange}/book_100ms.parquet
data/processed/{date}/{exchange}/trades_100ms.parquet
data/processed/{date}/{exchange}/ticker_1s.parquet
data/processed/{date}/{exchange}/liquidations_100ms.parquet
data/processed/{date}/{exchange}/features_base_100ms.parquet
```

Definition du grid :

- 100 ms pour lead-lag et executions intraday rapides.
- 1 s pour features microstructure legeres.
- 1 min pour beta residual, funding, basket rotation.

## 4. Phase B - Features communes

Objectif : un socle partage par toutes les strategies.

### B1. Prix et returns

Features :

```text
mid
best_bid
best_ask
spread
spread_bps
log_return_1s
log_return_5s
log_return_15s
log_return_30s
log_return_1m
log_return_5m
log_return_15m
log_return_1h
realized_vol_1m
realized_vol_5m
realized_vol_1h
```

Implementation :

- asof join backward sur grille commune
- pas de forward fill au-dela d'un seuil max, par exemple 2 s pour book rapide
- flag `stale_book=true` si la derniere update est trop ancienne

### B2. Order book et liquidite

Features :

```text
book_imbalance_l1
depth_bid_10
depth_ask_10
depth_usd_10bps
depth_usd_25bps
effective_spread_bps
estimated_slippage_bps_by_notional
```

Utilisation :

- filtre d'entree
- sizing
- cout d'execution
- regime `thin_book`

### B3. Beta rolling

Modeles :

```text
r_coin = alpha + beta_SOL * r_SOL + beta_BTC * r_BTC
r_coin = alpha + beta_SOL * r_SOL + beta_BTC * r_BTC + beta_ETH * r_ETH
```

Fenetrages a tester :

- 1 h
- 4 h
- 1 jour
- 7 jours

Contraintes :

- estimation rolling sans lookahead
- winsorisation des returns extremes
- fallback beta si donnees insuffisantes
- stockage de `beta_stability` et `r2`

### B4. Funding et open interest

Features :

```text
funding_rate
funding_rate_z_7d
next_funding_time
time_to_funding
open_interest
oi_change_1m
oi_change_5m
oi_change_1h
oi_z_7d
```

Utilisation :

- cout de portage
- filtre de crowding
- distinction continuation vs exhaustion apres liquidation

### B5. Liquidations

Features minimum :

```text
liq_notional_10s
liq_notional_30s
liq_notional_1m
liq_count_10s
liq_count_30s
liq_count_1m
liq_forced_buy_notional_1m
liq_forced_sell_notional_1m
liq_side_imbalance_1m
liq_surprise_1m
liq_acceleration
post_liq_return_5s
post_liq_return_30s
```

Definitions :

```text
liq_side_imbalance =
  (forced_buy_notional - forced_sell_notional) / total_liq_notional

liq_surprise =
  liq_notional_1m / median_liq_notional_1m_30d

liq_acceleration =
  liq_notional_10s / max(liq_notional_1m, epsilon)
```

Regimes :

```text
normal
forced_selling
forced_buying
post_liquidation_exhaustion
squeeze_continuation
toxic_spread
thin_book
```

## 5. Phase C - Moteur d'execution

Objectif : separer le signal de la realite d'execution.

### C1. Cout model

Creer `backtest/execution/costs.py`.

Parametres :

```text
maker_fee_bps
taker_fee_bps
entry_latency_ms
exit_latency_ms
slippage_model
min_notional
tick_size
lot_size
funding_cost
```

Modeles a supporter :

- `top_of_book_taker` : entree au ask pour long, bid pour short.
- `maker_then_taker_hedge` : maker sur jambe riche, hedge taker apres fill.
- `depth_sweep` : slippage selon taille et profondeur L2.
- `fixed_bps` : baseline conservative.

### C2. Fill model

Simuler :

- fill immediat taker
- fill maker probabiliste selon queue simplifiee
- leg risk en cross-exchange
- timeout hedge
- flatten si hedge impossible

Resultats par trade :

```text
entry_ts_signal
entry_ts_fill
exit_ts_signal
exit_ts_fill
side
qty
notional
gross_pnl_bps
fees_bps
slippage_bps
funding_bps
net_pnl_bps
max_adverse_excursion_bps
max_favorable_excursion_bps
```

### C3. Sizing

Regles initiales :

- notional fixe par trade pour comparer les strategies.
- cap par profondeur disponible.
- cap par volatilite realisee.
- reduction de taille en regime liquidation intense.

Exemple :

```text
size = min(
  target_notional,
  5% depth_usd_10bps,
  volatility_cap,
  regime_cap
)
```

## 6. Phase D - Strategie 1 : lead-lag SOL -> JUP/PYTH/JTO

Priorite : tres haute. C'est deja le script le plus avance.

Hypothese :

```text
SOL bouge en premier, les beta coins reagissent avec retard.
```

Signal :

```text
r_SOL_{horizon} depasse un seuil
BTC ne contredit pas le move
expected_return_coin = beta_SOL * r_SOL
mispricing = expected_return_coin - actual_return_coin
```

Entree :

- pump SOL et coin lagging : long coin, short SOL hedge.
- dump SOL et coin lagging : short coin, long SOL hedge.

Filtres :

- spread coin <= seuil
- spread SOL <= seuil
- profondeur suffisante
- BTC pas oppose
- pas de book stale
- liquidations compatibles avec continuation ou catch-up

Horizons a tester :

- signal : 1 s, 5 s, 15 s
- sortie : 5 s, 10 s, 30 s, 2 min, 5 min
- latence : 20 ms, 50 ms, 100 ms, 250 ms, 500 ms

Experiences :

1. Sans hedge.
2. Hedge SOL beta 50%.
3. Hedge SOL beta 100%.
4. Avec filtre BTC.
5. Avec filtre liquidation SOL.
6. Avec filtre liquidation coin.
7. Avec reduction de taille pendant liquidations sur les deux jambes.

Metrique cle :

```text
mispricing_bps bucket -> future hedged return net
```

Critere de passage :

- relation monotone entre mispricing et return futur.
- PnL net positif sur plusieurs jours.
- edge restant apres latence >= 100 ms.
- pas concentre sur un seul coin ou une seule journee.

## 7. Phase E - Strategie 2 : SOL beta-neutral residual mean reversion

Priorite : tres haute, strategie la plus propre pour backtest portfolio.

Hypothese :

```text
JUP/PYTH/JTO ont un beta SOL/BTC stable a court terme.
Les residuals extremes mean-revert.
```

Modele :

```text
r_coin = alpha + beta_SOL * r_SOL + beta_BTC * r_BTC + epsilon
residual = r_coin - expected_return
z = zscore(residual, rolling_window)
```

Entree :

```text
z > +2.5 -> short coin, long hedge SOL/BTC ou basket
z < -2.5 -> long coin, short hedge SOL/BTC ou basket
```

Sortie :

- z revient entre -0.5 et +0.5
- time stop
- stop loss residual
- regime devient toxic
- funding devient defavorable

Horizons :

- bars : 1 min, 5 min
- holding : 5 min, 15 min, 30 min, 1 h, 4 h
- beta window : 1 h, 4 h, 1 jour, 7 jours
- zscore window : 1 h, 4 h, 1 jour

Experiences :

1. Beta SOL seul.
2. Beta SOL + BTC.
3. Beta SOL + BTC + ETH si donnees ajoutees.
4. Residual sans liquidation.
5. Residual avec filtre liquidation continuation.
6. Residual avec filtre post-liquidation exhaustion.
7. Residual avec OI/funding controls.

Tests statistiques :

- ADF sur residual/spread.
- half-life du residual.
- stabilite beta.
- out-of-sample mensuel.
- decay du signal par horizon.

Critere de passage :

- Sharpe net robuste hors echantillon.
- half-life compatible avec holding period.
- exposition nette SOL/BTC proche de zero.
- PnL pas explique par 3 evenements extremes.

## 8. Phase F - Strategie 3 : cross-exchange arb meme coin

Priorite : moyenne-haute, mais depend de donnees Binance + Bybit synchronisees.

Hypothese :

```text
Le meme perp JUP/PYTH/JTO diverge temporairement entre Binance et Bybit.
```

Signal :

```text
spread = log(mid_bybit) - log(mid_binance)
z = zscore(spread, window)
```

Entree :

```text
z > threshold -> short Bybit rich, long Binance cheap
z < -threshold -> long Bybit cheap, short Binance rich
```

Mais le signal doit etre calcule en net executable :

```text
edge_net =
  executable_spread_bps
  - fees_both_legs
  - slippage_both_legs
  - expected_leg_risk
```

Filtres liquidation :

- eviter si liquidation intense sur une seule venue pousse la jambe riche.
- attendre deceleration du flow avant mean reversion.
- reduire taille si spread book devient thin.

Experiences :

1. Mid spread theorique.
2. Bid/ask executable spread.
3. Avec frais taker/taker.
4. Maker rich leg + taker hedge.
5. Avec liquidation filter.
6. Avec leg failure simulation.

Metriques specifiques :

- convergence time.
- max adverse spread widening.
- leg risk loss.
- PnL par exchange rich/cheap.
- proportion de trades ou edge disparait avant fill.

Critere de passage :

- edge net positif apres execution conservative.
- drawdown limite pendant cascades.
- pas dependant uniquement du mid spread.

## 9. Phase G - Strategie 4 : funding spread Binance vs Bybit

Priorite : moyenne, plus lente et plus propre a evaluer.

Hypothese :

```text
Le meme coin a un funding plus favorable sur un exchange que l'autre.
On short la jambe qui paie le plus et long la jambe qui coute le moins.
```

Signal :

```text
net_funding_edge =
  funding_short_leg
  - funding_long_leg
  - expected_basis_risk
  - fees_amortized
```

Entree :

- funding edge positif apres couts.
- basis zscore pas extreme contre la position.
- profondeur suffisante.
- temps avant funding suffisant.

Sortie :

- funding converge.
- basis adverse depasse stop.
- liquidation/crowding risk augmente.
- fin de fenetre funding.

Experiences :

1. Funding capture sans basis filter.
2. Funding capture avec basis filter.
3. Avec OI/funding zscore crowding.
4. Avec liquidation risk cap.
5. Holding 1 funding period.
6. Holding multi funding periods.

Metriques :

- funding captured.
- basis PnL.
- fees/slippage.
- net carry.
- worst basis excursion.
- margin imbalance.

Critere de passage :

- PnL vient du funding, pas d'une direction coin.
- basis risk controle.
- edge survives apres fees d'entree/sortie.

## 10. Phase H - Strategie 5 : rotation intra-basket JUP/PYTH/JTO

Priorite : moyenne-basse, car les coins ne representent pas exactement le meme risque fondamental.

Hypothese :

```text
Un coin du panier SOL ecosystem devient trop fort/faible relativement aux autres.
```

Signal :

```text
basket_return = moyenne vol-adjusted(JUP, PYTH, JTO)
relative_strength_i = return_i - basket_return
z_i = zscore(relative_strength_i)
```

Entree :

- short le plus overextended.
- long le plus underextended.
- hedge SOL si le basket entier a du beta.

Filtres :

- news/events manuels a exclure si disponibles.
- funding extreme.
- volume anormal.
- unlock/airdrop/governance si calendrier ajoute.
- liquidation regime.

Experiences :

1. Pair top vs bottom.
2. Portfolio dollar neutral.
3. Portfolio vol neutral.
4. Avec hedge SOL.
5. Avec event exclusion.
6. Avec liquidation exhaustion filter.

Critere de passage :

- PnL non explique par SOL beta.
- stable par paire.
- pas detruit par events idiosyncratiques.

## 11. Phase I - Liquidation overlay incremental

Objectif : mesurer si les liquidations ajoutent vraiment de la valeur apres controle des variables deja visibles.

Pour chaque strategie, comparer :

```text
Modele A: signal de base
Modele B: signal de base + liquidations
Modele C: signal de base + returns + volume + OI + vol + spread + book imbalance
Modele D: Modele C + liquidations
```

Question importante :

```text
Est-ce que D bat C hors echantillon ?
```

Si non, les liquidations sont probablement un proxy du move deja visible.

Tests a faire :

- PnL pendant cascades vs hors cascades.
- hit rate avec/sans liquidation filter.
- tail losses avec/sans liquidation filter.
- drawdown pendant forced selling/buying.
- turnover.
- trade delay cause par liquidation filter.
- trades inverses : continuation vs exhaustion.

Interactions prioritaires :

```text
SOL liquidation shock * JUP residual mispricing
SOL liquidation shock * JTO residual mispricing
SOL liquidation shock * PYTH residual mispricing
coin liquidation deceleration * residual extreme
liq_intensity_both_legs * size reduction
```

Horizons de prediction :

- 5 s
- 15 s
- 30 s
- 1 min
- 5 min
- 15 min

## 12. Phase J - Walk-forward et robustesse

Decoupage initial :

```text
train:      jours 1-20
validation: jours 21-25
test:       jours 26-30
```

Puis walk-forward mensuel quand assez de donnees :

```text
fit params sur mois M
trade mois M+1
roll forward
```

Parametres a optimiser uniquement sur train/validation :

- seuil zscore
- beta window
- zscore window
- stop loss
- time stop
- max spread
- min depth
- liquidation threshold
- latency assumption
- hedge ratio

Robustesse :

- grille de seuils, pas un seul optimum.
- perturbation des fees +/- 25%.
- slippage x1, x2, x3.
- latence x1, x5, x10.
- random drop de donnees.
- exclusion des meilleurs 1%, 5%, 10% trades.
- PnL par jour et par symbole.

## 13. Metriques standard

Pour chaque backtest :

```text
gross_pnl_bps
net_pnl_bps
fees_bps
slippage_bps
funding_bps
sharpe
sortino
hit_rate
avg_win
avg_loss
profit_factor
max_drawdown
max_intraday_drawdown
turnover
trades_per_day
avg_holding_time
tail_loss_1pct
tail_loss_5pct
exposure_SOL
exposure_BTC
exposure_by_symbol
pnl_by_symbol
pnl_by_regime
pnl_by_hour
pnl_by_vol_regime
pnl_by_funding_regime
```

Rapports attendus :

```text
data/reports/{strategy}/{run_id}/summary.md
data/reports/{strategy}/{run_id}/trades.parquet
data/reports/{strategy}/{run_id}/daily_pnl.parquet
data/reports/{strategy}/{run_id}/metrics.json
data/reports/{strategy}/{run_id}/plots/
```

## 14. Tests unitaires prioritaires

Ajouter `tests/` avec :

- pas de lookahead dans `join_asof`.
- rolling beta utilise seulement le passe.
- zscore rolling exclut la barre courante si necessaire.
- side liquidation correctement mappe.
- PnL long/short correct.
- hedge PnL correct.
- fees appliquees a l'entree et a la sortie.
- funding applique au bon intervalle.
- spread bps correct.
- slippage depth sweep correct.
- time stop et exit zscore corrects.

Tests d'integration :

- un petit dataset synthetique ou le signal doit gagner.
- un dataset synthetique ou les couts doivent rendre le trade perdant.
- cross-exchange avec leg failure.
- liquidation filter qui bloque un trade.

## 15. Ordre de travail recommande

### Sprint 1 - Socle donnees

- [ ] Creer package `backtest/`.
- [ ] Extraire loaders Polars depuis `scripts/backtest_leadlag.py`.
- [ ] Definir schemas communs.
- [ ] Normaliser Bybit raw -> processed.
- [ ] Ajouter checks de qualite donnees.
- [ ] Ajouter premiers tests unitaires.

### Sprint 2 - Lead-lag production

- [ ] Transformer `scripts/backtest_leadlag.py` en module `backtest/strategies/lead_lag.py`.
- [ ] Ajouter CLI `scripts/run_backtest.py --strategy lead_lag`.
- [ ] Ajouter report summary + trades parquet.
- [ ] Tester grilles horizon/latence/hedge.
- [ ] Ajouter features liquidation SOL et coin.
- [ ] Comparer avec/sans liquidation overlay.

### Sprint 3 - Beta residual mean reversion

- [ ] Implementer rolling beta SOL/BTC.
- [ ] Implementer residual/zscore rolling.
- [ ] Implementer entries/exits zscore.
- [ ] Ajouter hedge portfolio.
- [ ] Ajouter funding/slippage.
- [ ] Ajouter ADF, half-life, beta stability.
- [ ] Walk-forward daily puis monthly.

### Sprint 4 - Liquidation regimes

- [ ] Implementer features liquidation 10s/30s/1m.
- [ ] Implementer regime labels.
- [ ] Ajouter tests side mapping.
- [ ] Mesurer incremental value A/B/C/D.
- [ ] Produire rapport `liquidation_overlay.md`.

### Sprint 5 - Binance + cross-exchange

- [ ] Ajouter downloader/collector Binance.
- [ ] Ajouter normalisation Binance.
- [ ] Charger exchange info Binance et Bybit.
- [ ] Construire dataset synchronise Binance/Bybit.
- [ ] Implementer cross-exchange executable spread.
- [ ] Ajouter leg risk et timeout hedge.
- [ ] Backtester JUP/PYTH/JTO sur les deux venues.

### Sprint 6 - Funding spread

- [ ] Normaliser funding Binance/Bybit.
- [ ] Calculer net funding edge.
- [ ] Ajouter basis zscore.
- [ ] Ajouter carry attribution : funding PnL vs basis PnL.
- [ ] Backtester holdings 1 et multi funding periods.

### Sprint 7 - Basket rotation

- [ ] Implementer basket vol-adjusted.
- [ ] Ajouter top/bottom selection.
- [ ] Ajouter hedge SOL optionnel.
- [ ] Ajouter event filters manuels.
- [ ] Evaluer si la strategie ajoute quelque chose apres beta residual.

## 16. Priorisation finale

Ordre de validation :

1. `lead_lag` : meilleur potentiel intraday, deja commence.
2. `beta_residual` : meilleur socle robuste et portfolio-friendly.
3. `liquidation_overlay` : a tester comme increment sur 1 et 2.
4. `cross_exchange` : vrai arbitrage, mais necessite donnees multi-exchange propres.
5. `funding_spread` : lent, propre, utile quand Binance est integre.
6. `basket_rotation` : interessant, mais plus fragile fondamentalement.

Definition d'une strategie "prometteuse" :

- PnL net positif hors echantillon.
- Edge visible avant optimisation fine.
- Robustesse aux couts.
- Robustesse a la latence.
- PnL reparti sur plusieurs jours.
- Exposition SOL/BTC controlee.
- Tail losses acceptables pendant liquidations.
- Logique economique coherente avec les regimes observes.

## 17. Commandes cibles

Interface CLI souhaitee :

```bash
python scripts/normalize_data.py --exchange bybit --date 2026-05-04

python scripts/build_features.py \
  --exchange bybit \
  --date 2026-05-04 \
  --grid 100ms \
  --symbols SOLUSDT,JUPUSDT,PYTHUSDT,JTOUSDT,BTCUSDT

python scripts/run_backtest.py \
  --strategy lead_lag \
  --exchange bybit \
  --start 2026-05-04 \
  --end 2026-05-10 \
  --config configs/lead_lag.yaml

python scripts/run_backtest.py \
  --strategy beta_residual \
  --exchange bybit \
  --start 2026-05-04 \
  --end 2026-06-04 \
  --config configs/beta_residual.yaml

python scripts/report_results.py \
  --run-id lead_lag_20260504_001
```

## 18. Premier jalon concret

Le premier jalon utile est :

```text
Un backtest lead-lag Bybit reproductible sur 7 jours,
avec rapport automatique,
comparant sans liquidation vs avec liquidation overlay,
et montrant la courbe mispricing -> future return net par coin.
```

Livrables du jalon :

- `backtest/` package minimal.
- CLI `run_backtest.py`.
- config YAML.
- report markdown.
- trades parquet.
- metrics JSON.
- tests anti-lookahead et PnL.

Ce jalon dira rapidement si l'edge SOL impulse / beta catch-up merite d'etre industrialise ou si le focus doit passer au residual mean reversion plus lent.
