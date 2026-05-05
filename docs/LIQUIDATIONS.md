# Liquidations et arbitrage

## 1. En cross-exchange arb, les liquidations aident peu

### Exemple

```text
JUP Binance = 0.9200
JUP Bybit   = 0.9140
spread      = 65 bps
```

Tu peux penser :

```text
short Binance
long Bybit
```

Mais si le spread existe parce qu’il y a une cascade de shorts liquidés sur Binance, donc des forced buys, le prix Binance peut rester cher ou continuer à spike.

Dans ce cas, la liquidation te dit surtout :

- Attention, le spread est ouvert par un flow violent.
- Ne pas shorter trop tôt.
- Attendre que le flow décélère.

Donc en cross-exchange :

```text
liquidation     = timing / risk filter
pas liquidation = arbitrage edge
```

Il faut aussi faire attention à la qualité du flux :

- Sur Binance USD-M, le stream liquidation ne pousse que la plus grosse liquidation par symbole dans chaque fenêtre de 1000 ms, donc il est censuré.
- Bybit `allLiquidation`, lui, documente un push de toutes les liquidations toutes les 500 ms.

## 2. En stat arb SOL ecosystem, elles sont plus utiles

Là, oui, les liquidations peuvent vraiment aider.

Ton modèle de base serait :

```text
expected_return_JUP = beta_SOL * return_SOL + beta_BTC * return_BTC
residual_JUP = actual_return_JUP - expected_return_JUP
```

Puis tu ajoutes les liquidations comme features :

```text
residual_JUP
liq_SOL_intensity
liq_JUP_intensity
liq_side_imbalance
OI_change
volume_shock
spread_bps
```

### Exemple concret

```text
SOL dump -1.5% en 1 min
grosses long liquidations SOL
JUP n’a fait que -0.4%
beta historique attend -1.8%
```

Résultat possible :

```text
=> JUP est probablement en retard
=> short JUP / long SOL hedge
```

Mais scénario inverse :

```text
SOL dump -1.5%
grosses long liquidations SOL
OI chute fortement
sell pressure ralentit
JUP a déjà dump -3.5%
```

Résultat possible :

```text
=> JUP a peut-être overreact
=> long JUP / short SOL hedge
```

Même événement, deux trades opposés selon le contexte. C’est pour ça que la liquidation seule ne suffit pas.

## 3. Les liquidations améliorent surtout les regime labels

Je les utiliserais pour classer le marché :

- normal regime
- forced selling regime
- forced buying regime
- post-liquidation exhaustion
- squeeze continuation
- toxic spread regime

Puis chaque stratégie a ses règles.

### Spread mean reversion

Tu veux plutôt trader après :

- liquidation intensity décélère
- OI baisse
- volume agressif ralentit
- spread reste extrême
- book se stabilise

### Lead-lag

Tu peux trader pendant :

- SOL liquidation shock
- JUP / PYTH / JTO pas encore ajustés
- spread / depth encore tradables

### Cross-exchange arb

Tu veux éviter :

- liquidation sur une seule venue
- spread qui s’élargit encore
- book thin
- latence élevée

## 4. La meilleure utilisation : filtre d’entrée

Pour un trade SOL/JUP :

```python
if residual_zscore_JUP > 2.5:
    short JUP / long SOL
```

J’ajouterais :

```python
if liquidation_intensity_JUP high and direction supports continuation:
    do not fade yet

if liquidation_intensity_JUP high but decelerating:
    allow mean reversion

if liquidation_intensity_SOL high and JUP lagging:
    allow lead-lag trade

if liquidation_intensity high on both legs:
    reduce size or skip
```

Donc les liquidations ne remplacent pas ton signal. Elles décident si le signal est :

- tradable
- à ignorer
- à retarder
- à inverser

## 5. Test propre à faire

Tu peux mesurer très simplement si elles ajoutent de la valeur.

### Modèle A : sans liquidations

```text
signal = residual_zscore_SOL_beta
```

### Modèle B : avec liquidations

```text
signal = residual_zscore_SOL_beta
       + liquidation_intensity
       + liquidation_imbalance
       + OI_change
```

Compare :

- Sharpe net
- hit rate
- avg trade
- max drawdown
- tail losses
- PnL pendant cascades
- PnL hors cascades
- turnover
- slippage

Mais le test important est l’incrémental :

> Est-ce que les liquidations améliorent le signal après avoir déjà contrôlé pour les variables suivantes ?

Variables à contrôler :

- return récent
- volume
- OI
- volatilité
- spread
- book imbalance

Si les liquidations n’ajoutent rien après ces variables, elles sont juste un proxy du move déjà visible.

## 6. Features utiles

Je construirais ça :

```text
liq_notional_10s
liq_notional_30s
liq_notional_1m

liq_count_10s
liq_count_30s
liq_count_1m
```

### Imbalance

```text
liq_side_imbalance =
    (forced_buy_notional - forced_sell_notional)
    / total_liq_notional
```

### Surprise

```text
liq_surprise =
    liq_notional_1m / median_liq_notional_1m_30d
```

### Accélération

```text
liq_acceleration =
    liq_notional_10s / liq_notional_1m
```

### Post-liquidation return

```text
post_liq_return =
    return after liquidation burst
```

### OI drop

```text
oi_drop =
    OI_now - OI_before_event
```

Attention au nommage :

```text
forced sell = souvent longs liquidés
forced buy  = souvent shorts liquidés
```

Mais vérifie toujours le champ exact de chaque exchange, parce que certains flux donnent le côté de l’ordre de liquidation, pas la position long/short.

## 7. Pour SOL/JUP/PYTH/JTO, mon intuition

Les liquidations aident davantage sur :

- JUP
- JTO

que sur PYTH, probablement parce que JUP/JTO sont plus directement perçus comme “Solana beta / Solana DeFi beta”.

Je testerais :

```text
SOL liquidation shock -> JUP next return
SOL liquidation shock -> JTO next return
SOL liquidation shock -> PYTH next return
```

Horizons :

- 5s
- 15s
- 30s
- 1m
- 5m
- 15m

Et surtout :

```text
SOL liquidation shock + JUP underreaction
```

Pas juste :

```text
SOL liquidation shock
```

Le vrai signal est l’interaction :

```text
edge = liquidation_shock * residual_mispricing
```

Pas la liquidation seule.

## Verdict

Oui, les liquidations peuvent aider en arbitrage, mais surtout comme overlay.

### Cross-exchange arb

```text
liquidations = danger / timing filter
```

### SOL beta stat arb

```text
liquidations = feature utile pour continuation vs exhaustion
```

### Lead-lag SOL -> ecosystem

```text
liquidations = bon trigger potentiel
```

### Funding / basis arb

```text
liquidations = crowding / unwind risk indicator
```

La règle que j’utiliserais :

> Ne jamais entrer juste parce qu’il y a liquidation.

Entrer seulement si :

- spread / residual est extrême
- liquidation explique pourquoi il est extrême
- le flow ralentit ou crée un retard exploitable
- le coût d’exécution reste inférieur à l’edge attendu
