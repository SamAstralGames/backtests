# Stat arb SOL ecosystem : JUP / PYTH / JTO

Sur JUP/PYTH/JTO, ce sera rarement de l’arbitrage pur. C’est plutôt du stat arb / beta-neutral basket trading autour de SOL.

Un point important : JUP/PYTH/JTO sont bien tradables en perp sur Binance/Bybit d’après les pages de marché actuelles, donc l’idée est testable sur les deux venues. Mais la liquidité et les frais décideront si c’est tradable ou seulement joli en backtest.

Oui, mais je ne l’appellerais pas arbitrage SOL-ecosystem au sens strict. JUP, PYTH et JTO ne sont pas des claims équivalents sur le même actif. C’est plutôt :

```text
SOL ecosystem stat arb
= trading de spreads / residuals entre SOL et ses beta coins
```

Et ça peut être intéressant.

JUP, PYTH et JTO sont tous tradables en perps sur Binance et Bybit d’après les pages de marché actuelles : Binance liste `JUPUSDT`, `PYTHUSDT` et `JTOUSDT` en USDⓈ-M perpetuals, et Bybit liste aussi `JUPUSDT`, `PYTHUSDT` et `JTOUSDT` en USDT perpetuals.

## Verdict rapide

Oui, c’est une piste valable.

Mais le meilleur angle n’est pas :

```text
JUP vs PYTH vs JTO = arbitrage
```

C’est plutôt :

- SOL bouge -> les beta coins réagissent avec retard / excès
- JUP/PYTH/JTO divergent -> le spread mean-revert
- funding / perp premium divergent entre Binance et Bybit

Donc je testerais 4 stratégies :

1. Cross-exchange arb sur le même coin
2. SOL beta-neutral basket
3. Lead-lag SOL -> JUP/PYTH/JTO
4. Funding spread entre Binance et Bybit

## 1. Cross-exchange arb sur le même coin

### Exemple

```text
JUPUSDT Binance perp trop cher
JUPUSDT Bybit perp moins cher
```

Trade :

```text
=> short JUP Binance
=> long JUP Bybit
```

Tu trades la convergence du prix ou tu captures une divergence de funding.

C’est le plus “arbitrage” des setups.

### Signal

```text
spread = log(mid_bybit) - log(mid_binance)
z = zscore(spread, window = 1h à 24h)
```

### Entrée

```python
if z > 3:
    short Bybit rich leg
    long Binance cheap leg

if z < -3:
    long Bybit cheap leg
    short Binance rich leg
```

Mais il faut intégrer :

- fees taker/maker
- slippage des deux jambes
- latence entre exchanges
- risque de leg non rempli
- funding différentiel
- borrow / transfer / collateral constraints

Pour les specs symboles, tick size, lot size, min notional et règles de trading, Binance expose `/fapi/v1/exchangeInfo`, et Bybit expose Get Instruments Info. Ton bot doit donc charger ces contraintes dynamiquement au démarrage.

### Exécution propre

1. Placer maker sur la jambe riche
2. Quand rempli, hedge taker immédiatement sur la jambe cheap
3. Si pas hedge en X ms, flatten

Mais attention : sur des coins comme JUP/PYTH/JTO, la profondeur peut disparaître vite. Tu dois mesurer le spread net réaliste, pas le spread mid.

## 2. Le vrai edge potentiel : SOL beta-neutral stat arb

Ici, tu ne paries pas directement sur la direction du marché. Tu neutralises l’exposition SOL/BTC et tu trades l’écart relatif.

### Modèle simple

```text
r_JUP  = α + β_SOL * r_SOL + β_BTC * r_BTC + ε_JUP
r_PYTH = α + β_SOL * r_SOL + β_BTC * r_BTC + ε_PYTH
r_JTO  = α + β_SOL * r_SOL + β_BTC * r_BTC + ε_JTO
```

Le signal est le résiduel :

```text
residual_i = return_i - expected_return_i
z_i = zscore(residual_i)
```

### Exemple

```text
SOL +2.0%
BTC +0.3%

Le modèle attend :
JUP  +3.0%
PYTH +2.4%
JTO  +2.8%

Réel :
JUP  +5.2%
PYTH +2.2%
JTO  +2.5%
```

Conclusion :

```text
=> JUP est trop fort
=> short JUP
=> long panier hedge SOL/PYTH/JTO
```

L’idée :

- short coin trop fort
- long coin / panier trop faible
- hedger le beta SOL
- sortir quand le residual revient vers 0

Ça me plaît plus que l’idée liquidation pure, parce que :

- horizon plus lent : 5 min à 4 h
- moins dépendant du fill sub-second
- backtest plus propre
- utilisable sur plusieurs coins
- compatible avec funding / OI / liquidation filters

## 3. Lead-lag : SOL impulse -> ecosystem coins

C’est probablement le setup le plus exploitable en intraday.

### Hypothèse

```text
SOL bouge en premier
JUP/PYTH/JTO suivent avec retard
```

### Signal

```text
SOL return 1s / 5s / 15s très positif
BTC stable ou confirme
JUP/PYTH/JTO n’ont pas encore pricé leur beta habituel
spread/depth OK
=> long le laggard
```

Inversement pour un dump.

### Exemple

```text
SOL +40 bps en 10s
JUP attendu +60 bps selon beta
JUP actuel +20 bps
```

Trade :

```text
=> long JUP
=> hedge short SOL proportionnel au beta
```

### Sortie

- target = expected beta catch-up
- time stop = 10s / 30s / 2min
- stop = SOL impulse invalidée

Là, ton stack Rust est utile. Pas besoin d’être colocated comme un market maker pur, mais il faut quand même des streams propres :

- SOLUSDT trades/depth
- JUPUSDT trades/depth
- PYTHUSDT trades/depth
- JTOUSDT trades/depth
- funding
- open interest
- liquidations

Bybit est particulièrement intéressant pour ton overlay liquidation, parce que son stream `allLiquidation.{symbol}` annonce pousser toutes les liquidations toutes les 500 ms sur USDT/USDC/inverse contracts.

## 4. Funding spread entre Binance et Bybit

Autre stratégie très propre : même coin, deux exchanges, funding différent.

### Exemple

```text
JUP funding Binance très positif
JUP funding Bybit neutre ou négatif
```

Trade :

```text
=> short JUP Binance
=> long JUP Bybit
=> capter funding net
```

Tu es quasi market-neutral sur le coin, mais exposé à :

- basis divergence
- liquidation risk
- exchange risk
- margin imbalance
- slippage d’entrée / sortie

Binance décrit le funding comme un paiement périodique entre longs et shorts visant à ancrer le perp au spot/index. Bybit décrit aussi ses USDT perps comme des contrats sans expiration utilisant un mécanisme de funding pour suivre le sous-jacent.

### Signal minimal

```text
net_funding_edge =
    funding_short_leg
    - funding_long_leg
    - expected_basis_risk
    - fees_amortized
```

Entrée seulement si :

- `net_funding_edge_8h` > 20-30 bps annualized-equivalent ajusté au risque
- `basis_zscore` pas extrême contre toi
- liquidité suffisante

Sur JUP/PYTH/JTO, il peut y avoir plus de dislocations que sur BTC/ETH, donc c’est intéressant. Mais la liquidité est moins robuste.

## 5. Rotation intra-basket JUP/PYTH/JTO

Là, tu ignores partiellement SOL et tu trades les relatifs internes.

### Exemple

```text
basket_return = moyenne vol-adjusted de JUP, PYTH, JTO

relative_strength_JUP  = return_JUP - basket_return
relative_strength_PYTH = return_PYTH - basket_return
relative_strength_JTO  = return_JTO - basket_return
```

Trade :

- short le plus overextended
- long le plus underextended
- hedge SOL si le basket entier a du beta

### Exemple concret

```text
JUP +8%
PYTH +2%
JTO +3%
SOL +2%
```

Trade possible :

```text
=> short JUP
=> long PYTH/JTO
=> éventuellement short/long SOL pour neutraliser beta
```

C’est séduisant, mais attention : JUP, PYTH et JTO n’ont pas exactement la même nature.

- Jupiter est très lié à l’activité DeFi / liquidité sur Solana.
- Pyth est un réseau d’oracles multi-chaînes avec price feeds.
- Jito est lié au liquid staking / MEV Solana.

Donc parfois la divergence est justifiée. Il faut filtrer les events :

- airdrop
- unlock
- governance
- listing
- incident Solana
- news protocole
- funding extrême
- volume anormal

## Le modèle que je testerais en premier

Je ferais un SOL beta-neutral residual model.

### Univers

- SOLUSDT
- JUPUSDT
- PYTHUSDT
- JTOUSDT
- optionnel : WIF, BONK, RAY, W, TNSR si liquides

### Features

- return_1m, 5m, 15m, 1h
- SOL beta rolling
- BTC beta rolling
- volume z-score
- OI z-score
- funding z-score
- spread bps
- book depth
- liquidation pressure
- cross-exchange premium

### Signal

```text
expected_return_i =
    beta_sol_i * return_SOL
    - beta_btc_i * return_BTC
    - beta_eth_i * return_ETH

residual_i = actual_return_i - expected_return_i
z_i = zscore(residual_i, rolling_window)
```

### Entry

```python
if z_i > +2.5:
    short coin_i
    long hedge basket

if z_i < -2.5:
    long coin_i
    short hedge basket
```

### Exit

- `z_i` revient entre -0.5 et +0.5
- time stop
- spread / funding / liquidation regime se dégrade

### Holding period à tester

- 5 min
- 15 min
- 30 min
- 1 h
- 4 h

Je commencerais à 15 min / 1 h, pas sub-second. Tu veux d’abord prouver que le spread mean-revert sans que l’exécution te détruise.

## Backtest propre

Pour chaque coin :

1. Construire séries mid-price 1s ou 1m
2. Calculer log returns
3. Estimer beta rolling contre SOL/BTC
4. Calculer residual
5. Z-score residual
6. Simuler long/short beta-neutral
7. Soustraire fees + slippage + funding
8. Walk-forward par mois

### Métriques importantes

- Sharpe net
- hit rate
- avg win / avg loss
- turnover
- max drawdown
- PnL par coin
- PnL par régime SOL up/down/range
- PnL par funding regime
- PnL par volatilité
- exposition nette SOL/BTC

Le critère clé : le PnL ne doit pas être seulement :

- long beta Solana déguisé
- short volatility déguisé
- capturé sur 3 journées extrêmes
- détruit par funding

## Piège majeur : corrélation ≠ cointegration

JUP/PYTH/JTO peuvent être très corrélés à SOL, mais ça ne veut pas dire que leurs spreads mean-revert.

À tester explicitement :

- ADF test sur spread
- half-life du residual
- stabilité du beta
- out-of-sample par mois

Si le half-life est instable ou > ton horizon de trading, tu n’as pas une stratégie de stat arb. Tu as juste un pari relatif.

## Mon classement des variantes

### 1. Meilleure piste : SOL impulse / beta catch-up

Pourquoi :

- logique microstructure claire
- JUP/PYTH/JTO peuvent lagger SOL
- horizon 10s-5min
- compatible Rust

### 2. Meilleure piste robuste : SOL beta-neutral residual mean reversion

Pourquoi :

- backtestable
- moins dépendant de la latence
- plus portfolio-friendly

### 3. Meilleur vrai arbitrage : funding spread Binance vs Bybit sur JUP/PYTH/JTO

Pourquoi :

- market-neutral
- horizon plus lent
- moins de slippage si bien exécuté

### 4. Plus dangereux : JUP/PYTH/JTO basket rotation sans hedge SOL
