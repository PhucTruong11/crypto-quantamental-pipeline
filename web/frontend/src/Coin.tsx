import AAVE from '@web3icons/core/svgs/tokens/background/AAVE.svg.js'
import ADA from '@web3icons/core/svgs/tokens/background/ADA.svg.js'
import APT from '@web3icons/core/svgs/tokens/background/APT.svg.js'
import AR from '@web3icons/core/svgs/tokens/background/AR.svg.js'
import ARB from '@web3icons/core/svgs/tokens/background/ARB.svg.js'
import ATOM from '@web3icons/core/svgs/tokens/background/ATOM.svg.js'
import AVAX from '@web3icons/core/svgs/tokens/background/AVAX.svg.js'
import BNB from '@web3icons/core/svgs/tokens/background/BNB.svg.js'
import BTC from '@web3icons/core/svgs/tokens/background/BTC.svg.js'
import CAKE from '@web3icons/core/svgs/tokens/background/CAKE.svg.js'
import COMP from '@web3icons/core/svgs/tokens/background/COMP.svg.js'
import CRV from '@web3icons/core/svgs/tokens/background/CRV.svg.js'
import DOGE from '@web3icons/core/svgs/tokens/background/DOGE.svg.js'
import DOT from '@web3icons/core/svgs/tokens/background/DOT.svg.js'
import DYDX from '@web3icons/core/svgs/tokens/background/DYDX.svg.js'
import ETH from '@web3icons/core/svgs/tokens/background/ETH.svg.js'
import FET from '@web3icons/core/svgs/tokens/background/FET.svg.js'
import FIL from '@web3icons/core/svgs/tokens/background/FIL.svg.js'
import GMX from '@web3icons/core/svgs/tokens/background/GMX.svg.js'
import GRT from '@web3icons/core/svgs/tokens/background/GRT.svg.js'
import HBAR from '@web3icons/core/svgs/tokens/background/HBAR.svg.js'
import IMX from '@web3icons/core/svgs/tokens/background/IMX.svg.js'
import JUP from '@web3icons/core/svgs/tokens/background/JUP.svg.js'
import LDO from '@web3icons/core/svgs/tokens/background/LDO.svg.js'
import LINK from '@web3icons/core/svgs/tokens/background/LINK.svg.js'
import LTC from '@web3icons/core/svgs/tokens/background/LTC.svg.js'
import METIS from '@web3icons/core/svgs/tokens/background/METIS.svg.js'
import NEAR from '@web3icons/core/svgs/tokens/background/NEAR.svg.js'
import OP from '@web3icons/core/svgs/tokens/background/OP.svg.js'
import PENDLE from '@web3icons/core/svgs/tokens/background/PENDLE.svg.js'
import PEPE from '@web3icons/core/svgs/tokens/background/PEPE.svg.js'
import POL from '@web3icons/core/svgs/tokens/background/POL.svg.js'
import RAY from '@web3icons/core/svgs/tokens/background/RAY.svg.js'
import RNDR from '@web3icons/core/svgs/tokens/background/RNDR.svg.js'
import RUNE from '@web3icons/core/svgs/tokens/background/RUNE.svg.js'
import SEI from '@web3icons/core/svgs/tokens/background/SEI.svg.js'
import SOL from '@web3icons/core/svgs/tokens/background/SOL.svg.js'
import STRK from '@web3icons/core/svgs/tokens/background/STRK.svg.js'
import STX from '@web3icons/core/svgs/tokens/background/STX.svg.js'
import SUI from '@web3icons/core/svgs/tokens/background/SUI.svg.js'
import SUSHI from '@web3icons/core/svgs/tokens/background/SUSHI.svg.js'
import TAO from '@web3icons/core/svgs/tokens/background/TAO.svg.js'
import TRX from '@web3icons/core/svgs/tokens/background/TRX.svg.js'
import UNI from '@web3icons/core/svgs/tokens/background/UNI.svg.js'
import USDT from '@web3icons/core/svgs/tokens/background/USDT.svg.js'
import XRP from '@web3icons/core/svgs/tokens/background/XRP.svg.js'
const icons: Record<string,string> = { AAVE, ADA, APT, AR, ARB, ATOM, AVAX, BNB, BTC, CAKE, COMP, CRV, DOGE, DOT, DYDX, ETH, FET, FIL, GMX, GRT, HBAR, IMX, JUP, LDO, LINK, LTC, METIS, NEAR, OP, PENDLE, PEPE, POL, RAY, RNDR, RUNE, SEI, SOL, STRK, STX, SUI, SUSHI, TAO, TRX, UNI, USDT, XRP, RENDER: RNDR }

export const names: Record<string,string> = {
  BTC:'Bitcoin', ETH:'Ethereum', BNB:'BNB', SOL:'Solana', XRP:'XRP', DOGE:'Dogecoin',
  LINK:'Chainlink', AVAX:'Avalanche', ADA:'Cardano', TAO:'Bittensor', DOT:'Polkadot',
  ARB:'Arbitrum', APT:'Aptos', TRX:'TRON', LTC:'Litecoin', AAVE:'Aave', NEAR:'NEAR Protocol',
  INJ:'Injective', UNI:'Uniswap', OP:'Optimism', ATOM:'Cosmos', GRT:'The Graph', ENA:'Ethena',
  STX:'Stacks', RUNE:'THORChain', HBAR:'Hedera', IMX:'Immutable', AR:'Arweave', FIL:'Filecoin',
  JUP:'Jupiter', WIF:'dogwifhat', POL:'Polygon', RAY:'Raydium', CAKE:'PancakeSwap', FET:'Fetch.ai',
  SUI:'Sui', RENDER:'Render', ONDO:'Ondo', ZK:'ZKsync', CRV:'Curve', COMP:'Compound', LDO:'Lido',
}

export function Coin({symbol,size = 30}:{symbol:string;size?:number}) {
  const svg = Object.hasOwn(icons, symbol) && icons[symbol]
  return svg
    ? <img className="coin" alt="" src={'data:image/svg+xml,' + encodeURIComponent(svg)} width={size} height={size} />
    : <span aria-hidden="true" className="coin" style={{width:size,height:size}}>{symbol.slice(0,2)}</span>
}
