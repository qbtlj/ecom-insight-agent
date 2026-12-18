"""Generate and seed deterministic multi-competitor TWS ANC earbud reviews.

Usage:
    .venv/bin/python scripts/seed_reviews.py

Features:
    - 4 simulated anonymized TWS ANC earbuds (SKU-A ~ SKU-D)
    - 110 reviews per product (440 total): REV-A001..REV-D110
    - Realistic rating split (~45% 1-2★, 20% 3★, ~35% 4-5★ with low-info praise)
    - Language split (~75% en, ~25% zh): Amazon SKUs English-dominant, Shopee mixed
    - Deterministic output via random.seed(42) and fixed date window
    - Idempotent execution via PostgreSQL upsert + stale seed cleanup
"""

from __future__ import annotations

import asyncio
import random
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import delete, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from app.db.models import Product, Review  # noqa: E402
from app.db.session import async_session_factory, dispose_engine, init_db  # noqa: E402

SEED = 42
CATEGORY = "TWS 主动降噪蓝牙耳机"
REVIEWS_PER_PRODUCT = 110
START_DATE = date(2026, 6, 15)
END_DATE = date(2026, 12, 15)

ALL_PAIN_ASPECTS = (
    "battery",
    "comfort",
    "connectivity",
    "after_sales",
    "logistics_packaging",
    "call_quality",
    "build_quality",
    "anc_noise",
)


@dataclass(frozen=True)
class ProductSpec:
    sku: str
    prefix: str
    brand: str
    name: str
    price: Decimal
    platform: str
    primary_pain_1: str
    primary_pain_2: str
    signature_praise: str
    # Exact per-SKU plan (totals = 110; across 4 SKUs: 198 neg 45%, 88 mid 20%, 154 pos 35%)
    rating_counts: tuple[int, int, int, int, int]  # (1★, 2★, 3★, 4★, 5★)
    en_count: int  # across 4 SKUs: 330/440 = 75.0% (Amazon ~83%, Shopee 50%)
    fluff_count: int  # subset of 4-5★ tagged "general_praise"


PRODUCT_SPECS: tuple[ProductSpec, ...] = (
    ProductSpec(
        sku="SKU-A",
        prefix="A",
        brand="AeroSound",
        name="AeroSound Pro X",
        price=Decimal("59.99"),
        platform="Amazon",
        primary_pain_1="battery",
        primary_pain_2="comfort",
        signature_praise="anc_performance",
        rating_counts=(22, 28, 22, 16, 22),  # 50 neg, 22 mid, 38 pos
        en_count=92,
        fluff_count=10,
    ),
    ProductSpec(
        sku="SKU-B",
        prefix="B",
        brand="PulseBeat",
        name="PulseBeat Air 3",
        price=Decimal("39.99"),
        platform="Amazon",
        primary_pain_1="connectivity",
        primary_pain_2="after_sales",
        signature_praise="value_for_money",
        rating_counts=(23, 26, 22, 17, 22),  # 49 neg, 22 mid, 39 pos
        en_count=92,
        fluff_count=10,
    ),
    ProductSpec(
        sku="SKU-C",
        prefix="C",
        brand="NovaBuds",
        name="NovaBuds Studio",
        price=Decimal("49.99"),
        platform="Shopee",
        primary_pain_1="logistics_packaging",
        primary_pain_2="call_quality",
        signature_praise="design_and_battery",
        rating_counts=(21, 29, 22, 15, 23),  # 50 neg, 22 mid, 38 pos
        en_count=55,
        fluff_count=10,
    ),
    ProductSpec(
        sku="SKU-D",
        prefix="D",
        brand="ZenAudio",
        name="ZenAudio Lite",
        price=Decimal("29.99"),
        platform="Amazon",
        primary_pain_1="build_quality",
        primary_pain_2="anc_noise",
        signature_praise="portability_and_price",
        rating_counts=(24, 25, 22, 16, 23),  # 49 neg, 22 mid, 39 pos
        en_count=91,
        fluff_count=10,
    ),
)

# ---------------------------------------------------------------------------
# Shared opening / closing fragments (platform-aware where needed)
# ---------------------------------------------------------------------------

ZH_OPENERS = [
    "在{platform}上花了${price}入手的这款{name}，用了差不多两周来写个真实反馈。",
    "前阵子对比了好几款降噪耳机，最后冲着销量选了{name}，目前深度使用十来天。",
    "买了大概一个月，平时每天都在用这款{name}，来写个真实反馈。",
    "之前那副旧耳机弄丢了，趁活动在{platform}下单了{name}，刚用了一周多。",
    "看测评博主推荐才买的{name}，到手实测了半个月，说说实际感受。",
    "为了出差和日常办公特意配的{name}，${price}的价位本来预期不算低。",
    "帮家里人一起凑单买的{name}，我自己先戴着测了十几天，回来补条追评。",
    "作为经常坐地铁和飞机的重度耳机用户，这副{name}我连续用了三周。",
    "刚开始拆箱还挺期待的，但{name}用过两周之后，问题慢慢全暴露出来了。",
    "在{platform}翻了半天评论才下决心买{name}，现身说法供后面想买的朋友参考。",
    "上个月底在{platform}买的{name}，算下来每天大概戴三四个小时。",
    "本来打算在公司和家里放两副，先买了一副{name}试水，结果用了一周多就纠结了。",
]

ZH_OPENERS_POS = [
    "在{platform}花${price}入手的{name}，已经连续用了快一个月，整体超出预期。",
    "对比了三四款同价位耳机后选了{name}，目前日常用了两周多，来给个认真好评。",
    "上一副耳机坏掉后临时在{platform}下单了{name}，没想到越用越顺手。",
    "看朋友推荐买了{name}，${price}能做到这个水准确实让我挺惊喜的。",
    "这副{name}是买来通勤和出差用的，实战三周下来非常稳，回来追评一下。",
    "趁着{platform}促销拍下的{name}，用了一阵子，综合体验对得起口碑。",
    "平时每天听歌加开会至少四小时，{name}到手半个多月，基本挑不出大毛病。",
    "抱着试试看的心态在{platform}买了{name}，结果成了我包里使用率最高的配件。",
    "刚拿到{name}时没抱太大期望，毕竟才${price}，实际用下来真香了。",
    "给老婆买了一副自己也跟着买了{name}，两副用了一个月，体验都很在线。",
]

ZH_VERDICTS_NEG = [
    "这个表现实在对不起${price}的价格，我已经准备在{platform}发起退货了。",
    "如果平时依赖耳机通勤或办公，建议直接绕道看别家型号，别像我一样踩坑。",
    "短期内大概率只能扔抽屉吃灰，真后悔当初没多花点预算买成熟大牌。",
    "整体体验拉胯，除非后续批次彻底改掉这个毛病，否则完全不推荐入手。",
    "凑合用了一周实在忍不了，已经重新下单别的品牌了，这副打算退掉。",
    "说实话有点失望，宣传页写得天花乱坠，实际到手差距太明显。",
    "冲着好评买的，结果踩了雷，劝注重稳定性的朋友下单前慎重考虑。",
    "只能说品控和调校还差得很远，不会再回购这个系列的产品了。",
    "哪怕再便宜十刀我也不会再买，日常使用太影响心情。",
    "真心希望厂家别光顾着堆参数，先把最基础的使用体验做好吧。",
]

ZH_VERDICTS_MID = [
    "总体算不上难用，但那个短板确实挺膈应人，给三星算是比较客观的评价。",
    "如果正好卡在${price}预算且不太在意这个缺点，其实可以考虑，否则建议再观望。",
    "目前先留着当办公室备用机，日常长途出行我还是得换回原来的老耳机。",
    "优缺点都非常鲜明，谈不上踩大雷但也绝对到不了闭眼入的程度。",
    "真想给 2.5 到 3 星之间，希望下一代能把这块短板补齐，那样就很有竞争力了。",
    "看在优点确实突出的份上没退货，但身边朋友问起来我还是会如实提醒这个坑。",
    "轻度使用勉强能接受，重度用户建议多对比两款再做决定。",
    "不功不过吧，对得起一部分期待，但距离省心好用还有一段距离。",
]

ZH_VERDICTS_POS = [
    "在${price}这个档位里很有竞争力，已经安利给同组两个同事了。",
    "如果近期想找一副省心的日常主力耳机，{name}完全可以放进购物车。",
    "总体非常满意，之后如果有需要会考虑再买一副放家里备用。",
    "用下来没有任何想退货的念头，五星好评实至名归。",
    "虽然肯定不能拿去跟两三百刀的旗舰硬碰硬，但在这个价位段绝对是优等生。",
    "希望品控能一直保持下去，算是今年在{platform}买得最值的小数码之一。",
    "对普通通勤党来说已经完全够用甚至略有富余，放心冲就行。",
    "细节处理挺贴心，用了一个多月依然稳定，值得推荐。",
]

EN_OPENERS = [
    "Picked up the {name} on {platform} for ${price} about two weeks ago as my daily driver.",
    "I ordered the {name} to replace my old commuter earbuds and have been testing them for nearly a month.",
    "After comparing several budget ANC buds on {platform}, I gave the {name} a shot ten days ago.",
    "Bought the {name} right before a work trip, hoping they would hold up for flights and office calls.",
    "I use earbuds three to four hours every day, so I put the {name} through real use over the past three weeks.",
    "Grabbed the {name} during a {platform} deal after seeing a lot of hype online.",
    "Been using the {name} since early last month for work, transit, and weekend errands.",
    "Honestly had decent expectations for the {name} at ${price}, especially given the spec sheet.",
    "I wanted a dependable second pair of wireless earbuds, so I tried the {name} from {platform}.",
    "Saw plenty of glowing reviews for the {name} and figured ${price} was worth a gamble.",
    "Using the {name} for roughly two hours a day on walks, calls, and desk work.",
    "Out of the box the {name} looked promising, though a couple of weeks of real wear told a different story.",
    "Ordered these {name} earbuds on {platform} because I needed ANC without dropping flagship money.",
    "Sharing an honest follow-up after living with the {name} for about a month.",
]

EN_OPENERS_POS = [
    "Picked up the {name} on {platform} for ${price} about a month ago and they have been awesome.",
    "Ordered the {name} after losing my old pair, and honestly I do not even miss the expensive ones.",
    "After spending an evening reading {platform} reviews, I took a chance on the {name}—so glad I did.",
    "Grabbed the {name} right before a busy travel week and they quickly became my go-to buds.",
    "I kept my expectations realistic at ${price}, yet the {name} pleasantly surprised me from day one.",
    "Bought the {name} for daily commuting and desk work, and three weeks later they are still going strong.",
    "Snagged a pair of {name} on {platform} after a friend let me try theirs.",
    "I wear earbuds almost four hours a day and the {name} have easily earned a spot in my pocket.",
    "Sharing a quick review after a solid month with the {name}—easily a standout at ${price}.",
    "Originally bought these {name} as a backup set, and now I reach for them more than my main pair.",
]

EN_VERDICTS_NEG = [
    "At ${price}, this is a dealbreaker for me and I am starting a return through {platform}.",
    "I would skip these if you rely on your earbuds every day and spend a bit more elsewhere.",
    "Really wanted to like them, but the frustration adds up fast. Definitely cannot recommend.",
    "They are going back in the drawer as an emergency backup at best—very disappointed overall.",
    "The marketing overpromises here; save yourself the headache and look at another pair.",
    "Not worth the hassle even at a discounted price. Returning mine before the window closes.",
    "I rarely leave one- or two-star reviews, yet this experience left me pretty frustrated.",
    "Save your ${price} and put it toward a more reliable brand instead.",
    "Sadly a miss for me—I already ordered a competing pair to replace them.",
    "Unless a future revision fixes this, I will not be buying from {brand} again.",
]

EN_VERDICTS_MID = [
    "Three stars feels fair: strong highs paired with one annoying flaw you cannot quite ignore.",
    "If you only listen in short bursts, they might work for you, otherwise keep looking.",
    "I decided to keep them as desk backups, though I still grab my older pair for long trips.",
    "Solid value in some areas, frustrating in others—a second-gen refresh could make these great.",
    "Hard to recommend blindly, yet not bad enough to box up and ship back.",
    "Decent for ${price} if you know the trade-off going in, just do not expect perfection.",
    "I would give these 3.5 stars if {platform} allowed it; great strengths, clear weak spot.",
    "Keeping them because of the positives, just make sure you can live with that drawback.",
]

EN_VERDICTS_POS = [
    "Easily one of the best budget tech buys I have made on {platform} this year.",
    "Would gladly buy these again—they punch comfortably above their ${price} price tag.",
    "Already recommended them to a coworker looking for reliable everyday earbuds.",
    "Obviously not trying to beat $250 flagships, yet for daily use I have zero complaints.",
    "Keeping these in my backpack permanently. Five stars and well earned.",
    "Super happy with the purchase so far; hope they keep holding up this well long term.",
    "If you are on the fence at ${price}, go ahead and grab them.",
    "No regrets at all—thinking about picking up a second pair for my gym bag.",
]

# ---------------------------------------------------------------------------
# Pain-point content banks (8 dimensions)
# ---------------------------------------------------------------------------

PAIN_BANKS: dict[str, dict[str, Any]] = {
    "battery": {
        "zh": {
            "titles_neg": [
                "续航严重虚标，根本撑不到宣传时间",
                "掉电太快了，出门半天直接罢工",
                "电量焦虑拉满，左右耳耗电还不一致",
                "标称8小时实测刚过3小时，太离谱",
                "待机耗电太严重，续航远不如宣传",
                "降噪一开电量肉眼可见往下掉",
                "单次续航崩了，低电量提示还一直响",
                "电池衰减明显，越用越不顶事",
                "续航缩水太严重，完全不够日常用",
                "电充得慢掉得快，体验很差",
            ],
            "titles_mid": [
                "降噪确实不错，但续航实在有点拉胯",
                "其他都还行，就是掉电比预期快很多",
                "短途通勤够用，长途续航有点捉急",
                "音质和佩戴凑合，续航是最大短板",
                "三天两头得充电，略微有点烦",
                "电量表现中下，胜在别的方面够强",
            ],
            "scenarios": [
                "每天早晚坐地铁加起来差不多两个半小时，习惯全程开中度降噪听播客，",
                "上次坐三小时的高铁去广州出差，上车前特意把耳机和充电仓都充到了满电，",
                "平时在开放式写字楼工位戴着隔离同事敲键盘声，音量一般开在 50% 左右，",
                "晚上在家刷网课和做题时连续佩戴，也没开什么高码率音频模式，",
                "周末飞了一趟四个小时的跨省航班，原本指望靠它安稳补个觉，",
                "上午开完两场 Zoom 视频会接着听会儿轻音乐，其实强度一点也不算高，",
                "平时去咖啡馆写方案一坐就是一个下午，几乎每隔几天就要带着出门，",
                "最近出差连着赶两趟车，中间根本没时间找插座给充电仓补电，",
                "日常就是中午午休听白噪音、下班走路听歌，一天累计不到四个小时，",
                "平时出门前都会把耳机和充电仓提前充满电放进背包，",
            ],
            "symptoms_neg": [
                "结果详情页标称开降噪能用 7 到 8 小时，我实测撑死 3 小时出头就直接关机了，虚标将近一半。",
                "更离谱的是右耳掉电永远比左耳快 25% 左右，左耳还剩三成电的时候右耳已经先断连罢工。",
                "而且电量掉到 20% 以后就像断崖一样，不到十分钟直接从 20% 跳到 0% 没任何缓冲。",
                "而且就算关着不用放充电仓里，过一晚仓体电量也会莫名其妙掉 15% 左右，漏电严重。",
                "算上充电仓也就能多充不到两次，原本以为一周充一次电，现在几乎两天一充。",
                "低电量提醒还特别烦人，从 20% 开始每隔一分钟就在耳边滴滴滴打断音乐，根本没法专心听。",
                "快充也名不副实，急着用时放回仓里充了 20 分钟，拿出来听不到半小时又报警了。",
                "刚买时还能勉强撑接近 4 小时，多用了阵子之后现在开降噪两个半小时左右就见底。",
                "最尴尬的是用到一半正专注呢，两只耳机先后提示电量不足自动熄火，非常扫兴。",
                "用 Type-C 线从空电充满整个充电仓要将近三个小时，充得慢掉得又快，非常折腾人。",
            ],
            "symptoms_mid": [
                "开着降噪单次大概只能坚持 3.5 到 4 小时，比宣传数据少了一截，下午还得摘下来放盒里回血。",
                "充电仓本身不算特别耐用，如果天天开降噪通勤，差不多三天就得找线插上充一次。",
                "左右耳电量略有偏差，通常相差 10% 到 15%，虽然还能用但看着手机弹窗总有点别扭。",
                "电量降到 15% 左右之后掉得明显变快，而且提示音频率偏高，开会时有点打断节奏。",
                "如果关掉降噪续航倒是能接受，可买降噪耳机就是为了开着降噪用，续航短板还是明显。",
                "长途飞行或者连续半天办公肯定撑不下来，中途必须放回盒子充十几二十分钟。",
            ],
            "followups": [
                "我试过把音量降到 40%、关掉双设备连接，也重新校准充放电两次，续航还是没啥起色。",
                "联系客服问是不是电池老化，对方只让我关掉降噪再测，这不等于白买降噪功能嘛。",
                "用秒表和手机电量记录连测了三天，每次误差不超过十分钟，基本排除了偶然情况。",
                "现在包里出门还得额外多带一根数据线和一个充电宝，完全失去了真无线图省心的意义。",
                "换过苹果原装 5V1A 充电头和电脑 USB 口慢充，充满后实际掉电速度依然没有任何改善。",
                "去论坛搜了一圈发现不少买了同款的人也在吐槽续航虚标，看来不是我单台运气不好。",
            ],
        },
        "en": {
            "titles_neg": [
                "Battery life is barely half of what is advertised",
                "Right earbud drains way faster than the left",
                "Constant battery anxiety on my commute",
                "Dies way too fast before the trip is even over",
                "Drains quickly even with moderate daily use",
                "Terrible battery drain with ANC turned on",
                "Sudden drop from 20% straight to dead",
                "Way too much time spent plugged into a charger",
                "Quick charge claim does not hold up at all",
                "Charging case loses juice overnight on its own",
            ],
            "titles_mid": [
                "Strong ANC, but the battery falls short",
                "Good for short trips, weak for long workdays",
                "Needs charging way more often than expected",
                "Solid earbuds held back by mediocre battery",
                "Great sound, just pack a charging cable",
                "Decent if you only listen a couple hours at a time",
            ],
            "scenarios": [
                "My daily train commute is about 90 minutes each way with ANC on at roughly 50% volume. ",
                "I took them on a three-and-a-half-hour domestic flight right after pulling them off a full charge. ",
                "I wear them in an open office to listen to podcasts while coding. ",
                "I always charge the case fully overnight before tossing it into my backpack for the day. ",
                "On a normal morning I only have two back-to-back Zoom calls and light Spotify playback. ",
                "I mostly use them at the coffee shop for studying with standard AAC and ANC enabled. ",
                "I listen to audiobooks during my lunch break and evening walk, maybe three hours total a day. ",
                "Last week I had a long afternoon of remote calls without a chance to step near an outlet. ",
                "Over the weekend I brought them along on a four-hour road trip as a passenger. ",
                "I keep the volume moderate around 45% and never even touch high-bitrate audio settings. ",
            ],
            "symptoms_neg": [
                "Instead of the advertised 8 hours, they barely make it past 3 hours before shutting off.",
                "The right bud consistently drops 25% faster than the left and dies while the left still reads 30%.",
                "Once the battery hits 20%, it plummets straight to zero in under eight minutes with zero warning buffer.",
                "The charging case even drains roughly 15% per night on standby, so I am plugging it in every other day.",
                "They beep with a loud low-battery chime every single minute below 20%, completely ruining the audio.",
                "The quick-charge claim is bogus too—15 minutes in the case gave me barely 30 minutes of playback.",
                "Total case capacity only gave me about one and a half extra charges instead of the multiple cycles promised.",
                "They started around four hours the first week and already feel closer to two and a half hours now.",
                "Refilling the empty charging case over USB-C also drags on for nearly three hours—slow to charge, fast to die.",
                "Both earbuds shut down right in the middle of my session with almost no realistic warning.",
            ],
            "symptoms_mid": [
                "I realistically get around 3.5 to 4 hours with ANC on, so I have to dock them mid-afternoon.",
                "The case only gives me about two full top-ups, which means charging every three days.",
                "Battery drain speeds up noticeably below 20%, and the low-battery tone is a bit too frequent.",
                "Turning ANC off stretches it out fine, though with ANC enabled it runs much shorter than advertised.",
                "There is usually a 10% to 15% gap between the left and right bud percentages by the end of a session.",
                "Short errands are completely fine, but long workdays or flights require a mid-trip top-up in the case.",
            ],
            "followups": [
                "I disabled multipoint, dropped volume to 40%, and updated firmware, with zero noticeable improvement.",
                "Now I have to pack a USB-C cable everywhere just to avoid running dead before getting home.",
                "Tested with two different wall adapters and logged the runtime across four days—same result.",
                "Support told me to turn off ANC to hit the spec number, which feels pretty misleading.",
                "Tried draining them completely and charging back to 100% twice to calibrate, still no change.",
                "Other reviewers mention the exact same runtime drop, so it does not seem like a one-off dud.",
            ],
        },
    },
    "comfort": {
        "zh": {
            "titles_neg": [
                "戴不到一小时耳朵就胀痛难受",
                "腔体太大太硌耳，小耳朵劝退",
                "耳塞又硬又滑，走路一直往下掉",
                "佩戴体验太差，摘下来耳廓发酸半天",
                "导管太粗，久戴耳道又胀又痒",
                "换完三副耳帽还是不贴合，很失望",
                "完全戴不住，跑步两分钟就松动",
                "人体工学设计有硬伤，戴久了头疼",
                "刚戴还行，半小时后开始顶软骨",
                "根本没法长时间办公佩戴",
            ],
            "titles_mid": [
                "降噪给力，但戴超过一小时有点胀耳",
                "声音挺好，就是对小耳道不太友好",
                "舒适度一般，需要经常摘下来歇歇",
                "换了小号耳塞好一点，久戴还是略酸",
                "佩戴感中规中矩，不适合侧躺或运动",
                "隔音不错但耳压偏重，稍微闷耳朵",
            ],
            "scenarios": [
                "我平时在办公室一写代码就是两三个小时，需要一直戴着耳机隔绝噪音，",
                "本身耳廓偏小，以前戴 AirPods Pro 用 S 码完全没压力，",
                "每天早上挤地铁站着听有声书，偶尔还要快走十几分钟换乘，",
                "晚上喜欢在图书馆刷题或者躺床上听会儿播客助眠，",
                "下班去健身房在跑步机上慢跑半小时，稍微出了点汗之后，",
                "周末坐长途大巴回老家，一路上想靠耳机安安静静看两部电影，",
                "周三连着开了两场一个半小时的跨部门评审会，全程没法摘耳机，",
                "日常戴着眼镜通勤，本来就担心耳廓受力点多会不舒服，",
                "刚拆封试戴前十分钟觉得贴合度还凑合，结果真正戴着出门办事，",
                "下午在咖啡馆赶 PPT，连着戴了一个多小时没挪窝，",
            ],
            "symptoms_neg": [
                "但这款腔体做得实在太厚重了，戴满四十分钟耳廓软骨就被顶得生疼，必须摘下来揉好一会儿。",
                "它的出音导管又粗又偏短，原装硅胶耳塞材质偏硬，塞进去之后耳道胀得发闷，久了还发痒。",
                "稍微走快点或者下巴嚼个口香糖，耳机就会慢慢往外滑，我每隔几分钟就得伸手往里按一下。",
                "开启降噪后耳压感异常强烈，像坐飞机刚起飞耳膜被吸住一样，戴久了甚至有点隐隐头晕。",
                "随机附赠的三套耳帽我都挨个试了，M 码塞不稳、S 码漏音严重、L 码根本塞不进去，进退两难。",
                "耳机外侧接缝处有一点点割手，摘下来照镜子发现耳屏那里直接被压出了一道红印。",
                "走路或稍微活动时晃动感特别明显，左耳好几次差点滑落，有一次还直接掉到了地上。",
                "靠在椅背或稍微侧躺时就更别想了，耳机往外凸出一大截，一压到就硬生生往耳道里顶。",
                "为了防止滑落只能硬往里塞紧，结果两小时后整个外耳又酸又痛，摘掉半小时才缓过来。",
                "对我这种普通亚洲耳型明显不太友好，重心偏外导致总有种随时要坠落的不安全感。",
            ],
            "symptoms_mid": [
                "短时间戴个四五十分钟没问题，但超过一个半小时耳廓边缘还是会有明显的压迫感。",
                "原装耳塞稍微偏硬一点，刚塞进去时耳道有轻微异物感，需要花几天慢慢适应。",
                "静态坐着办公很稳，不过走路幅度大或者出汗多的时候左耳偶尔会松动，得扶一下。",
                "开强降噪时耳压略重，虽然隔音确实好，但连续戴太久会觉得耳朵发闷想摘下来透气。",
                "腔体比我之前那副略大一圈，小耳朵女生可能会觉得稍微顶着耳骨，不算无感佩戴。",
                "短时间戴着听歌或看剧还行，如果指望戴着它连续熬夜赶工或者侧睡那肯定不太现实。",
            ],
            "followups": [
                "后来自己又花钱在外面买了第三方慢回弹海绵耳塞，虽然稍微稳了一点，但腔体顶耳骨的问题无解。",
                "按照说明书把耳机柄往后旋转调整了各种角度，也看了官方佩戴教学视频，依然坚持不了太久。",
                "让耳朵比较大的男朋友试戴了一晚上，他都说超过一个半小时就开始觉得耳道发酸。",
                "现在只能每听四十分钟定个闹钟摘下来透五分钟气，用得实在太小心翼翼了。",
                "早知道舒适度这样，哪怕降噪弱一点我也宁愿选一副更轻巧贴耳的款式。",
                "另外原装耳塞特别容易沾耳垢和灰尘，而且换完小号耳帽后降噪密封性又跟着下降了一截。",
            ],
        },
        "en": {
            "titles_neg": [
                "Hurts my ears after 30 minutes of wear",
                "Bulky shell and stiff tips—terrible fit",
                "Keeps slipping out while walking",
                "Way too much ear pressure with ANC on",
                "Nozzle is too wide for smaller ears",
                "Uncomfortable enough that I had to stop using them",
                "Leaves my outer ears sore and red",
                "Could not get a comfortable seal with any tip size",
                "Heavy, awkward fit that feels like it will fall out",
                "Great on paper, painful in real life",
            ],
            "titles_mid": [
                "Great noise blocking, but gets sore on long sessions",
                "Slightly bulky fit, needed smaller tips",
                "Fine for an hour, uncomfortable beyond that",
                "A bit too much cabin pressure when ANC is maxed",
                "Good sound, average ergonomics for small ears",
                "Comfortable at first, slightly tiring past 90 minutes",
            ],
            "scenarios": [
                "I wear earbuds for two-hour focus blocks at my desk and normally never notice them. ",
                "I have slightly smaller ears and have always worn size S silicone tips comfortably. ",
                "I took these on my brisk 20-minute walk to the subway station every morning. ",
                "I tried to get through a full movie on an evening bus ride last weekend. ",
                "I wore them for a light gym session once a little sweat kicked in. ",
                "I kept them in during back-to-back afternoon meetings with no real break. ",
                "I like listening to podcasts while doing household chores around the apartment. ",
                "I wear glasses all day, so extra pressure around the outer ear stands out fast. ",
                "I spent an afternoon studying at the library hoping for all-day comfort. ",
                "For the first ten minutes they feel okay, then reality sets in during longer use. ",
            ],
            "symptoms_neg": [
                "The chunky shell digs straight into my outer ear cartilage and leaves a sore spot within 40 minutes.",
                "The oval nozzle is way too wide and the stock tips feel stiff, making my ear canals ache and itch.",
                "The buds slowly wiggle loose every few minutes whenever I talk or move, so I keep pushing them back in.",
                "Turning ANC on creates a heavy suction feeling like taking off in a plane—I actually got a mild headache.",
                "None of the included tips worked right: small broke the seal, medium slipped out, and large would not fit.",
                "The center of gravity sticks out too far, and the left bud actually popped straight out onto the floor once.",
                "A tiny ridge along the seam presses against my tragus and leaves a visible red mark when I take them off.",
                "To stop them from sliding I have to wedge them in tight, which makes my ears throb for half an hour afterward.",
                "They stick out far enough that resting my head on a headrest or pillow shoves them deeper into my ear.",
                "The ergonomics just feel oversized and clumsy compared to slimmer earbuds I have owned.",
            ],
            "symptoms_mid": [
                "They feel okay for the first 45 minutes, though my ears start feeling fatigued past the 90-minute mark.",
                "The included silicone tips are a little stiff, so swapping to softer foam tips helped somewhat.",
                "They stay put while sitting still, yet I have to readjust them if I walk fast or chew gum.",
                "The ANC seal gives mild cabin pressure; totally bearable for commutes, just not all-day wear.",
                "The housing is slightly bulkier than average, so folks with smaller ears may feel mild soreness.",
                "Good enough for a single podcast episode, though I still need short breaks between long sessions.",
            ],
            "followups": [
                "Even aftermarket memory foam tips only fixed the slipping, not the bulky housing pressing my ear.",
                "Tried rotating the stems forward and backward per the manual, still cannot last a full meeting.",
                "My partner has larger ears and also complained about ear fatigue after about an hour.",
                "No point having solid sound if you dread putting them in your ears.",
                "Dropping down to the smallest tips eased the ache slightly, though passive isolation took a noticeable hit.",
                "I end up setting a timer to pop them out every 45 minutes just to let my ears breathe.",
            ],
        },
    },
    "connectivity": {
        "zh": {
            "titles_neg": [
                "蓝牙天天断连，听歌一卡一卡的",
                "音画不同步太严重，看视频没法用",
                "走到地铁站和路口就疯狂丢信号",
                "左右耳经常不同步，甚至只连上一只",
                "双设备切换就是个灾难，经常卡死",
                "手机放裤兜里都会断断续续",
                "放回盒子不断连，早上起来手机还连着",
                "蓝牙稳定性极差，打游戏延迟感人",
                "开盖回连慢得要命，还得手动点",
                "信号抗干扰能力太弱了，很崩溃",
            ],
            "titles_mid": [
                "价格便宜但蓝牙偶尔抽风卡顿",
                "安静室内还行，人多地铁里会断一下",
                "听歌够用，看剧和打游戏延迟有点明显",
                "偶尔单耳连不上，放回盒子里再拿就好",
                "性价比挺高，就是连接稳定性差点意思",
                "双设备切换偶尔延迟两三秒，能忍",
            ],
            "scenarios": [
                "早高峰挤在人山人海的地铁换乘通道里，手机就揣在牛仔裤前兜，",
                "晚上躺床上用 iPad 追剧、刷 B 站视频，距离屏幕也就半米远，",
                "平时工作同时连着 MacBook Pro 和 iPhone，来电话时经常需要切设备，",
                "周末和朋友开黑打《王者荣耀》顺便开麦语音，开启了所谓的低延迟模式，",
                "在写字楼 Wi-Fi 路由器密布的工位上听歌，手机直接摆在眼前桌面上，",
                "傍晚沿着大马路十字路口慢跑，手机绑在左臂的运动臂包里，",
                "平时用完我都会顺手把耳机放回充电仓，用的时候再拿出来连手机，",
                "每天早上急着出门，打开充电仓盖子塞进耳朵准备直接播歌，",
                "在机场候机厅和商场这种人流密集的地方逛街听播客，",
                "在办公室开线上会议，手机和电脑就摆在离我不到两米的桌面上，",
            ],
            "symptoms_neg": [
                "结果每隔两三分钟音频就会突然卡顿一两秒，像以前听刮花的光盘一样，甚至直接彻底断开。",
                "看视频时画面里人物嘴型都闭上了声音才慢半拍出来，延迟估计有三四百毫秒，极其出戏。",
                "经常出现右耳有声左耳没声的幽灵断连，或者左右耳声音错开半拍产生诡异的回声感。",
                "设备明明就在一米以内，一转头信号就滋滋啦啦断断续续，穿墙能力更是几乎为零。",
                "只要在电脑和手机之间切一次音频源，耳机就有大概率直接卡死无声，必须关蓝牙重连。",
                "另外放回盒子里合上盖子经常不断开蓝牙，来电话时听筒没声音，害我漏接了好几个快递电话。",
                "一走到红绿灯路口或经过便利店门禁附近，音频立刻爆音并断连，抗干扰能力差到离谱。",
                "每次开盖回连都要等七八秒，有时候甚至死活搜不到，得进手机设置里删掉记录重新配对。",
                "打游戏时技能音效和脚步声完全滞后，所谓的游戏低延迟模式开了跟没开几乎没区别。",
                "用到关键时刻突然叮咚一声提示已断开，害我慌忙拔下来切设备外放，尴尬死了。",
            ],
            "symptoms_mid": [
                "在家里或安静办公室里连得挺稳，但一到人多的地铁站或十字路口偶尔会抖动断半秒。",
                "听纯音乐完全没问题，不过看口播类视频时仔细看还是能察觉到一点点音画延迟。",
                "大概每隔四五天会遇到一次开盖只有单耳出声的情况，塞回盒子合盖五秒再拿出来能恢复。",
                "双设备切换不算特别丝滑，电脑暂停后切到手机播放大概要等两三秒才出声。",
                "走开电脑五六米隔一堵薄墙就会开始出现轻微杂音，有效传输距离比官方写的短一些。",
                "偶发一次手机放盒后没及时断连，把充电触点擦了擦之后这几天倒是好多了。",
            ],
            "followups": [
                "我换了 iPhone 和安卓备用机两台手机交叉测试，也重置了五六次出厂设置，毛病照旧。",
                "以为是蓝牙缓存问题，把手机里其他旧蓝牙设备全清了、固件也升到最新，依然天天断。",
                "用棉签蘸酒精擦过充电仓金属触点，合盖不断连的问题还是隔三岔五复发。",
                "在开发者选项里强制从高码率切回 AAC 和 SBC 编码，抗干扰还是没有明显改善。",
                "本来就是图无线方便，结果现在连看个短视频都要切回有线耳机，太折腾了。",
                "身边同事买的同价位别家蓝牙 5.3 耳机在同一个地铁口就稳如泰山，差距太明显。",
            ],
        },
        "en": {
            "titles_neg": [
                "Constant Bluetooth dropouts near any crowd",
                "Awful audio lag when watching YouTube or Netflix",
                "Only one earbud connects half the time",
                "Stays connected to my phone inside the closed case",
                "Multipoint switching freezes the audio completely",
                "Stutters even when my phone is in my front pocket",
                "Flaky wireless signal—drops out randomly",
                "Terrible pairing experience, always needs resetting",
                "Left and right buds drift out of sync",
                "Low-latency mode barely helps with video delay",
            ],
            "titles_mid": [
                "Great price, though Bluetooth hiccups in busy areas",
                "Fine for music, noticeable lip-sync lag on video",
                "Occasional single-bud pairing quirk",
                "Solid indoors, drops briefly at busy crosswalks",
                "Good value, slightly sluggish multipoint switching",
                "Works fine mostly, just glitches once in a while",
            ],
            "scenarios": [
                "Walking through a crowded subway concourse with my phone sitting in my front jeans pocket, ",
                "Trying to stream YouTube and Netflix on my iPad at night from two feet away, ",
                "Switching between my MacBook and iPhone during a busy workday, ",
                "Just sitting at my office desk with the phone literally right next to my keyboard, ",
                "Even during simple everyday use around my apartment with no thick walls nearby, ",
                "Running past busy downtown intersections with my phone in an armband, ",
                "Standing in a crowded airport terminal listening to a podcast before boarding, ",
                "Playing casual mobile games on my phone with the advertised low-latency toggle enabled, ",
                "Popping the lid open on my way out the door expecting a quick auto-reconnect, ",
                "Walking two rooms over to grab water while staying connected to my laptop, ",
            ],
            "symptoms_neg": [
                "the audio stutters and drops out for a full second every couple of minutes—sometimes disconnecting entirely.",
                "there is an obvious lip-sync delay that makes dialogue videos and mobile gaming basically unwatchable.",
                "half the time only the right bud pairs, leaving the left dead until I forget the device and re-pair.",
                "they also stay connected inside the closed case, hijacking incoming phone calls while sitting in my bag.",
                "switching audio from laptop to phone frequently locks the sound up until I toggle Bluetooth off and on.",
                "simply turning my head causes crackling, static bursts, and brief cutouts.",
                "the left and right earbuds occasionally drift slightly out of sync, creating a weird echo effect.",
                "reconnecting takes seven or eight seconds—or fails outright—forcing me into Bluetooth settings repeatedly.",
                "Bluetooth drops mid-sentence on calls, sending me scrambling to switch back to the phone speaker.",
                "the wireless range feels tiny, breaking up as soon as I step more than ten feet away.",
            ],
            "symptoms_mid": [
                "it stays rock solid at home, though I get an occasional half-second stutter in packed train stations.",
                "music playback is totally smooth, but there is slight lag if you watch talking-head videos closely.",
                "maybe once a week one bud lags behind on reconnect, and docking it for five seconds clears it up.",
                "multipoint works eventually, just takes an extra two to three seconds to hand off cleanly.",
                "stepping behind a wall or more than 15 feet away causes mild breakup sooner than my older pair.",
                "once or twice a week I have to tap connect manually in my phone settings instead of auto-pairing.",
            ],
            "followups": [
                "Tested on both an iPhone 15 and a Pixel with the latest firmware and multiple factory resets—no luck.",
                "Even tried switching codecs and wiping the charging pins with isopropyl alcohol, still flaky.",
                "Ended up missing two important calls because the closed case refused to release Bluetooth.",
                "Wireless earbuds really have one main job, and staying connected should not be this hard.",
                "Cleared every other paired Bluetooth device on my phone and restarted, yet the stuttering persisted.",
                "A coworker's budget pair holds a steady link in the exact same subway station, so it is not just interference.",
            ],
        },
    },
    "after_sales": {
        "zh": {
            "titles_neg": [
                "售后态度极差，出问题只会推诿扯皮",
                "退换货慢得离谱，拖了我快三周",
                "保修期内找售后，客服一直踢皮球",
                "质保形同虚设，维权过程太累人",
                "回复全是机器人话术，根本不解决问题",
                "申请换新石沉大海，退款遥遥无期",
                "质量有瑕疵还要求买家自己掏退货运费",
                "遇到最差的一次跨境售后体验",
                "拍了三次视频还是拒绝直接换货",
                "售后一拖再拖，差点错过平台保障期",
            ],
            "titles_mid": [
                "耳机性价比还行，就是客服响应太慢",
                "最后虽然给退换了，但沟通成本太高",
                "客服态度客气但效率低，等了一周多",
                "希望别出故障，出问题联系售后挺费劲",
                "产品本身不错，售后流程明显拖后腿",
                "售后等了半个月，好在最终解决了",
            ],
            "scenarios": [
                "用了没几天发现右耳偶尔充不进电，我赶紧去{platform}后台联系卖家售后，",
                "收到后发现充电仓指示灯一直闪红灯且少了一副耳帽，当天就发消息找客服，",
                "没用多久左耳音量突然变得比右耳小一半，按保修卡说明提交了售后工单，",
                "因为发现有明显小瑕疵想在保障期内申请退换，在{platform}点完申请后，",
                "按照页面宣传的一年内只换不修去发邮件沟通换新，从发第一封信开始，",
                "刚用没多久充电接口就有点接触不良，我拍好故障照片和订单号发给客服，",
                "遇到质量问题并按要求提交了凭证后，我去问什么时候能安排换新或退款，",
                "想咨询质保和换货流程，前后联系了官方邮箱和{platform}店铺客服，",
                "遇到断连问题本来只是想换一副正常的良品，结果跟客服拉扯了很久，",
                "保修期内麦克风突然失灵，于是老老实实走官方售后换货流程，",
            ],
            "symptoms_neg": [
                "每次发消息都要等两三天才回一句复制粘贴的模板话术，让我反复重置、换线、重启手机，根本不看我发的内容。",
                "客服先是怀疑我人为进水或摔坏，又要求我用另一台手机连续拍三段一镜到底的故障视频才肯审核。",
                "好不容易同意退货，却不给提供预付退货面单，还要我自己先垫付高额运费寄到指定仓库。",
                "明明宣传一年质保，真出问题了却只肯退 5 美元或者发张店铺优惠券打发我，死活不同意换新。",
                "邮件和{platform}站内信互相踢皮球，这边让我找平台，平台又让我等品牌方邮件确认，拖了整整两周。",
                "退回的耳机显示签收快十天了依然不处理退款，每次催促都说“已加急反馈仓库核实”，毫无进展。",
                "我怀疑客服就是故意拖延时间想熬过{platform}的退货保护期，沟通到后面真是火大。",
                "最离谱的是换货前居然暗示我先给个五星好评才能优先安排补发，这种操作让人极其反感。",
                "一连换了三个不同署名的客服对接，每次都要我把问题描述、订单号和序列号从头再发一遍。",
                "最后折腾了二十多天实在忍无可忍，还是靠{platform}官方客服强行介入仲裁才把钱退回来。",
            ],
            "symptoms_mid": [
                "客服整体回复偏慢，基本隔 24 到 48 小时才回一条，来回确认几个细节就耗掉了一周时间。",
                "虽然最后还是顺利同意换新了，但中间要求补充的拍照和视频证明确实挺繁琐的。",
                "感觉前几轮回复明显是自动脚本，必须多催两次、语气严肃一点才转到真正能办事的人工客服。",
                "换货仓库处理周期偏长，从寄出旧件到收到新耳机前后等了快两周，好在新品目前没问题。",
                "沟通态度倒是挺礼貌，就是权限很低，稍微涉及退款金额都要层层请示导致效率很差。",
                "退款最后如数到账了，不过从签收到真正打款等了整整七个工作日，体验略显拖沓。",
            ],
            "followups": [
                "强烈建议大家如果遇到问题，千万别只在私信里慢慢等，留好聊天截图直接走{platform}官方纠纷通道。",
                "花三十多刀买东西倒不是差这几块钱，主要是被这种敷衍推诿的态度气得浪费了一大堆精力。",
                "好在下单时习惯性拍了开箱视频并保留了外包装序列号，不然估计连平台介入都说不清。",
                "产品哪怕便宜，售后跟不上也一样让人寒心，以后买电子产品真得先看看差评里的售后反馈。",
                "顺便提醒一下，保修卡上印的那个支持邮箱发过去三天都没回音，还是在平台内联系稍微快点。",
                "算上我搭进去的沟通时间和跑快递站的功夫，这次省下来的那点差价早就亏回去了。",
            ],
        },
        "en": {
            "titles_neg": [
                "Customer support gave me the runaround for weeks",
                "Warranty is basically useless—constant stalling",
                "Slowest return and refund process I have dealt with",
                "Only offered a $5 coupon for a defective unit",
                "Copy-paste bot replies, zero real help",
                "Had to escalate through platform support for a refund",
                "Horrible after-sales service, endless finger-pointing",
                "Asked me to pay return shipping on a faulty pair",
                "Three weeks later and still no replacement",
                "Support clearly tries to stall past the return window",
            ],
            "titles_mid": [
                "Good budget buds, but support takes forever to reply",
                "Got my replacement eventually after lots of back-and-forth",
                "Polite support, painfully slow turnaround",
                "Hope yours never breaks—returns are tedious",
                "Great product, sluggish customer service",
                "Resolved in the end, just required too much chasing",
            ],
            "scenarios": [
                "The left bud stopped charging after nine days, so I messaged the seller on {platform} for a replacement. ",
                "Mine arrived missing the small ear tips and showing a blinking red case LED, so I opened a ticket. ",
                "When the microphone failed early on, I reached out using the included one-year warranty card. ",
                "After returning a defective pair, tracking showed their warehouse received it days ago. ",
                "The right earbud volume dropped by half within weeks, so I filed a warranty claim with photos. ",
                "I just wanted a straightforward exchange inside the return window on {platform}. ",
                "The USB-C port started feeling loose and unreliable, so I contacted customer support right away. ",
                "After hitting repeated connection bugs, I asked for a warranty swap for a working unit. ",
                "When one earbud developed a loud crackle, I emailed the support address printed in the manual. ",
                "I sent my order ID, serial number, and a short clip of the defect on day one. ",
            ],
            "symptoms_neg": [
                "Every reply took two to three days of scripted troubleshooting that ignored everything I had already tried.",
                "They kept demanding additional uncut videos and serial-number photos before refusing a prepaid return label.",
                "Instead of honoring the advertised replacement warranty, they offered a $5 partial refund to keep them anyway.",
                "Email support and {platform} messaging bounced me back and forth for nearly three weeks with no resolution.",
                "They kept saying my refund was escalated to finance for ten straight days until I opened an official dispute.",
                "It honestly felt like they were stalling to run out the {platform} return clock.",
                "They even hinted I should leave a five-star review first to speed up the replacement, which felt super shady.",
                "They expected me to pay out-of-pocket shipping to return a clearly defective unit under warranty.",
                "First they blamed water damage without evidence, then went completely silent for five business days.",
                "The exchange dragged past two weeks with zero tracking number or clear timeline.",
            ],
            "symptoms_mid": [
                "Replies consistently took 24 to 48 hours each, turning a simple swap into a ten-day thread.",
                "They did replace the unit in the end, though the video verification steps felt excessive for a budget item.",
                "The agents were polite enough, just slow to authorize anything without manager sign-off.",
                "The refund went through eventually, nearly a full week after the return package was delivered.",
                "The first couple of messages felt completely automated until I pushed harder for a real agent.",
                "Communication was courteous, yet shipping out the replacement took almost two weeks.",
            ],
            "followups": [
                "Keep your unboxing photos and go straight through {platform} buyer protection if anything goes wrong.",
                "I only paid ${price}, yet the wasted time chasing support was way more annoying than the defect itself.",
                "Great hardware means little if the seller disappears the moment a unit fails.",
                "Three different reps answered my ticket and made me resend the order number every single time.",
                "Luckily I kept the original box and serial sticker, otherwise I doubt they would have helped at all.",
                "Always check recent reviews about warranty service before buying budget electronics.",
            ],
        },
    },
    "logistics_packaging": {
        "zh": {
            "titles_neg": [
                "跨境物流慢如蜗牛，外盒还压烂了",
                "包装太敷衍，收到时盒子整个瘪掉",
                "等了快三周才到，物流信息还卡着不动",
                "本来想送人的，外包装摔成这样根本拿不出手",
                "只套了个薄快递袋，连泡泡纸都没有",
                "清关卡了好几天，塑封膜都破了",
                "发货拖拉配送暴力，开箱心凉半截",
                "外盒压损严重，封口贴纸像被拆过",
                "时效比预计晚了一倍，体验极差",
                "跨境运输防护太差，担心里面早就震坏了",
            ],
            "titles_mid": [
                "耳机本身挺好看，就是物流等得太久",
                "外盒边角压瘪了，好在里面耳机没事",
                "包装简陋了点，跨境发货慢了两三天",
                "等了十二天才收到，着急用的话慎拍",
                "东西满意，但快递盒破损扣两星",
                "物流轨迹更新很慢，总算安全到货了",
            ],
            "scenarios": [
                "在{platform}下单时页面写着 5 到 7 天送达，我特意提前十天买来当朋友生日礼物，",
                "这次是{platform}跨境直发，从付款那天起我天天刷物流进度，",
                "本来计划下周出门旅游带上它，提前半个月就在{platform}拍下了，",
                "今天下班去驿站拿包裹，快递员递给我的时候我都愣住了，",
                "趁着{platform}大促买的，理解单量多可以稍微慢一两天，",
                "拆开快递袋准备拍个美美的开箱照，毕竟就是冲着这款颜值买的，",
                "家里人等着用新耳机上网课，催了我好几回怎么还没到，",
                "第一次在{platform}这家店买数码产品，对跨境运输防护本来还挺放心，",
                "物流状态在“已发往转运仓”和“清关中”整整卡了八天没有任何刷新，",
                "包裹淋了点雨送到门口，我赶紧拿进屋撕开外层包装检查，",
            ],
            "symptoms_neg": [
                "结果整整等了 19 天才收到，外层就随便套了一层薄薄的灰色塑料袋，连一圈气泡膜都没缠。",
                "产品彩盒四个角全部被压扁变形，正面还戳出一个大坑，塑封膜也撕裂了一半，完全没法送人。",
                "下单后过了整整五天卖家才真正交件扫描，接着在跨境分拣中心又滞留了快一周，比预计晚了十天。",
                "更让人膈应的是盒子底部的封口贴纸已经翘起沾满灰尘，里面说明书也皱巴巴的，像被人退货二次发的。",
                "因为完全没有纸箱和缓冲垫，里面的塑料内托直接被压裂，充电仓表面还多了一道细小的划痕。",
                "送货上门那天早就过了朋友生日，外盒还皱得像咸菜一样，我只能临时去线下另买礼物。",
                "问卖家物流卡住怎么办，对方回了一句“请耐心等待国际运输”就没下文了，连催件记录都没有。",
                "外包装被压瘪得连抽拉内盒都拔不出来，我硬扯才打开，数据线和耳帽袋全散在盒子角落里。",
                "明明是精密电子产品，打包却比十块钱的手机壳还敷衍，连最基本的瓦楞纸盒都不舍得给。",
                "快递派送前也不打电话，直接扔在门外淋潮了外纸盒，里面防潮袋都软塌塌的。",
            ],
            "symptoms_mid": [
                "前后等了大概十二三天才签收，比页面预估的慢了四五天，期间清关信息停更了三天让人挺着急。",
                "外层只包了很薄的一层气泡袋，所以彩盒两个边角还是被压瘪了，幸好里面的耳机本体完好无损。",
                "外盒被压得有点变形，如果是买来自己用其实无所谓，但这种包装程度绝对不适合当礼物直接送人。",
                "卖家发货速度一般，拖了三天才出物流单号，而且盒子边角略微磕碰，不过耳机本体倒还正常。",
                "外盒有点轻微磨损和压痕，封口倒是完好没拆封，如果能多加个硬纸箱套一下就完美了。",
                "物流时效确实不算快且包装偏薄，急着出差用的话建议至少提前两周下单，别卡着点买。",
            ],
            "followups": [
                "给卖家提个建议，加个几毛钱的加厚纸箱和双层泡泡纸能少掉一大半差评，真没必要在这省成本。",
                "虽然耳机目前开机还能正常出声，但看这盒子摔成这样，总担心里面电池或焊点留下暗伤。",
                "为了防止后续出问题扯皮，我一拿到压扁的包裹就全程录了开箱视频留底。",
                "如果只是自用且不赶时间，可能还能忍一下，但冲着送礼或急用买的朋友一定要提前避坑。",
                "希望能换一家靠谱点的跨境物流承运商，或者把页面预计送达时间写得真实一点。",
                "后来问客服能不能补个新包装盒或者补偿点优惠券，等了一天也没个痛快方案。",
            ],
        },
        "en": {
            "titles_neg": [
                "Took nearly three weeks and arrived completely crushed",
                "Zero protective packaging—box was smashed flat",
                "Ruined as a gift because of terrible shipping",
                "Stuck in transit for days, shrink wrap torn open",
                "Shipped in a flimsy poly mailer with no bubble wrap",
                "Way past the estimated delivery date",
                "Sloppy packing and painfully slow cross-border shipping",
                "Outer box dented and inner tray cracked",
                "Delayed over a week with frozen tracking",
                "Looks like someone stepped on my parcel",
            ],
            "titles_mid": [
                "Love the buds, just wish shipping were faster",
                "Box corners were dented, luckily earbuds survived",
                "Slow cross-border delivery and thin packaging",
                "Arrived five days late, product itself is fine",
                "Good earbuds, packaging could use more padding",
                "Not ideal for gifting due to scuffed box",
            ],
            "scenarios": [
                "I ordered this on {platform} ten days ahead of my sister's birthday since delivery said 5–7 days, ",
                "When the courier finally dropped the cross-border parcel at my door, ",
                "I picked these up for an upcoming trip with plenty of buffer time on {platform}, ",
                "Tracking sat frozen on sorting hub and customs clearance for almost a full week, ",
                "Opening the shipping bag after waiting nearly two and a half weeks, ",
                "I bought these partly for the sleek presentation shown on the {platform} listing, ",
                "Even expecting slightly slower cross-border shipping during a {platform} promo, ",
                "I pulled the parcel from my doorstep after it arrived days late, ",
            ],
            "symptoms_neg": [
                "it took 19 days to arrive and was tossed inside a thin poly mailer with zero bubble wrap or cardboard.",
                "the retail box was badly crushed on all four corners with torn shrink wrap—totally unusable as a gift.",
                "the inner plastic tray was actually cracked from the impact and the charging case had a tiny scuff.",
                "the seller did not even hand the parcel to the carrier for five days, missing the delivery window badly.",
                "the tamper seal looked peeled and dusty and the manual was crumpled, making it feel like a return.",
                "I literally had to pry the bent outer sleeve open just to get the earbuds out.",
                "the loose ear-tip pouch and cable were scattered around inside because the box was flattened.",
                "shipping dragged on twice as long as estimated and the seller gave zero help when I asked for a trace.",
            ],
            "symptoms_mid": [
                "delivery dragged out to 13 days—about four days past the estimate—with sparse tracking updates.",
                "the outer corners of the box arrived dented because there was only a single thin wrap of bubble sheet.",
                "the slightly crushed box is fine since I am keeping them, though I would never give it as a gift.",
                "shipping was sluggish at the start, yet everything inside worked properly once it showed up.",
                "the seller took three days just to hand off the parcel, leaving the carton mildly scuffed.",
                "definitely pad your delivery timeline by a week if you need these before a trip.",
            ],
            "followups": [
                "Adding a fifty-cent cardboard sleeve would have prevented all of this damage.",
                "Even though the earbuds turn on, I am nervous the internals took a hard drop during transit.",
                "I recorded an unboxing video the moment I saw the smashed mailer just in case I need a refund.",
                "Order at least two to three weeks early if you actually need these by a specific date.",
                "Electronics deserve a real outer box, not the same thin bag used for cheap phone cases.",
                "Had to rush out and buy a last-minute backup gift because the box arrived looking wrecked.",
            ],
        },
    },
    "call_quality": {
        "zh": {
            "titles_neg": [
                "通话收音太糊了，对方总说听不清",
                "户外一有风就全是呼呼声，没法打电话",
                "开会千万别用这副耳机，麦太差了",
                "环境音全录进去了，我说话反而像在水下",
                "打电话像隔着一堵墙，发微信语音也糊",
                "地铁和马路边接电话基本靠吼",
                "通话降噪形同虚设，风噪吵到对面挂断",
                "声称四麦降噪，实测不如十块有线麦",
                "微信语音发出去自己回听都嫌难听",
                "办公沟通噩梦，每次开会都得换手机",
            ],
            "titles_mid": [
                "颜值和续航很香，但户外通话确实一般",
                "室内打电话凑合，一出门风噪就很大",
                "听歌够用，重度语音会议用户慎选",
                "安静环境清晰，嘈杂地方收音会发闷",
                "通话表现勉强及格，别指望抗风噪",
                "麦稍微有点闷，但室内汇报还能听清",
            ],
            "scenarios": [
                "早高峰走在主干道边接老板打来的紧急电话，旁边只是正常车流和微风，",
                "下午在公司楼下咖啡馆露台开 Teams 周会，轮到我发言汇报进度时，",
                "下班骑共享单车回家路上，外卖小哥打电话确认收货地址，",
                "在地铁站台等车或者公交车上给家里人发微信语音，",
                "周末逛商场时接了个客户电话，周围人声确实稍微有点吵，",
                "哪怕是在稍微有点空调声的开放式办公室里开腾讯会议，",
                "晚上散步时跟朋友连麦聊天，外面风力大概也就两三级，",
                "出差在高铁候车室里和同事对接项目细节，",
                "开车时戴着单耳接听电话，车窗只是开了一条很小的缝，",
                "早上买完早餐拎着东西不方便掏手机，顺手用耳机回了一条 30 秒的语音，",
            ],
            "symptoms_neg": [
                "结果对面一连问了四遍“你在哪呢怎么这么糊”，说我声音听起来像闷在罐头或者水底下一样。",
                "稍微起一点风，麦克风里就全是呼呼啦啦的爆破风噪，朋友说吵得耳朵疼直接让我切回手机听筒。",
                "这耳机的麦像个全向吸尘器，旁边汽车喇叭声、报站声甚至路人聊天声录得比我人声还响亮。",
                "开会发言不到两分钟，同事在聊天框刷屏说我声音断断续续像机器人电子音，根本听不懂重点。",
                "自己点开刚发出去的微信语音回听了一下，底噪巨大、人声发尖又发虚，确实连我自己都听不下去。",
                "哪怕在安静的房间里说话，声音也偏远、发闷，对方一直以为我开了免提离手机两米远。",
                "详情页吹什么 AI 多麦通话降噪，实际在户外稍微有点噪声就把我的人声一块给切没了，吞字严重。",
                "只要在马路边接快递电话，我几乎得贴着嘴大声吼，最后还是乖乖摘下耳机贴手机耳朵边说。",
                "打电话时对方还偶尔反馈能听到轻微电流嗡嗡声和回声，谈正事根本不敢戴这副。",
                "连语音转文字的识别准确率都暴跌，以前九成准的话，用这副耳机读出来错得离谱。",
            ],
            "symptoms_mid": [
                "在安静的卧室或独立会议室里通话基本清晰，对方能正常听清，只是声音稍微有点发闷。",
                "一旦走到户外有风或者马路边，背景车流和风噪就会比较明显，偶尔需要把关键数字重复一遍。",
                "平时发短微信语音还算凑合，但如果经常要在嘈杂环境下开一小时以上的语音会议就不太合适。",
                "同事说听我说话感觉声音离得稍远，日常沟通没大碍，就是质感不如手机自带麦克风通透。",
                "听歌和追剧表现都很不错，唯独通话收音属于同价位中下游水平，谈重要客户时我还是习惯切手机。",
                "稍微捂一下麦克风位置抗风效果能好点，但走路时老这么干也不太方便。",
            ],
            "followups": [
                "为了排除手机网络问题，我专门在满格 5G 和 Wi-Fi 下用录音机和微信各自录了对比，确实是耳机麦不行。",
                "试过把降噪模式从强降噪切到关闭和通透，通话时的模糊感和风噪基本没有任何改善。",
                "现在一接到稍微重要点的电话，我第一反应就是赶紧摘耳机切换手机听筒，略微有点尴尬。",
                "如果你平时只听歌不怎么打电话，可能觉得无所谓；需要高频开会或外勤的强烈建议绕道。",
                "真希望后续固件能优化一下人声拾取算法，哪怕削弱一点背景音也好过现在全糊成一团。",
                "跟同事借了副同价位老款耳机在同一个路口试打，对方秒夸清晰多了，对比实在惨烈。",
            ],
        },
        "en": {
            "titles_neg": [
                "Microphone sounds muffled and underwater on calls",
                "Unusable outdoors—picks up every bit of wind",
                "Coworkers begged me to switch off these on Zoom",
                "Background noise is louder than my own voice",
                "Voice notes sound robotic and choppy",
                "So-called AI call noise reduction does nothing",
                "People keep asking me to repeat myself on calls",
                "Terrible wind noise even on a breezy walk",
                "Forget taking work calls with these earbuds",
                "Distant, tinny mic quality",
            ],
            "titles_mid": [
                "Great battery and look, mediocre mic outdoors",
                "Fine in a quiet room, struggles in windy streets",
                "Good for music, skip if you take calls all day",
                "Slightly muffled voice, still usable indoors",
                "Decent for casual calls, weak wind rejection",
                "Music shines, microphone is strictly average",
            ],
            "scenarios": [
                "Taking a quick call from my manager while walking along a moderately busy street, ",
                "Joining a weekly Teams call from a patio coffee table with a light breeze, ",
                "Sending voice messages while waiting on a noisy subway platform, ",
                "Even sitting in a mildly busy open office during a client check-in, ",
                "Answering a delivery driver while cycling home on a slightly breezy evening, ",
                "Calling family from a crowded shopping mall food court, ",
                "Walking the dog at dusk with just a light breeze and occasional passing cars, ",
                "Trying to record a quick 30-second WhatsApp voice note while carrying groceries, ",
            ],
            "symptoms_neg": [
                "everyone said I sounded muffled like I was talking from underwater or inside a tin can.",
                "the tiniest gust of wind turns into deafening roaring static, forcing me to switch back to my handset.",
                "the mic amplifies passing traffic, footsteps, and nearby chatter way louder than my actual voice.",
                "my voice came through choppy and robotic because the algorithm kept clipping off the ends of my words.",
                "I played back my own voice memo and honestly cringed—tinny, distant, and full of hiss.",
                "people kept asking if I was on speakerphone from across the room and made me repeat myself constantly.",
                "callers even reported a faint buzzing hum and slight echo whenever I tried to speak.",
                "even voice-to-text dictation accuracy tanked because the pickup is so muddy.",
            ],
            "symptoms_mid": [
                "people hear me fine inside a quiet bedroom or office, though my voice sounds a bit flat and distant.",
                "once I step outside into traffic or wind, callers pick up plenty of background noise and ask me to repeat numbers.",
                "short casual calls are okay, just do not count on these for long client calls on the go.",
                "it works well enough for quick voice notes, clearly below a phone mic in noisy spots.",
                "coworkers can understand me indoors, just without the crisp clarity of my laptop mic.",
                "cupping a hand near the stem helps in a breeze, though that is hardly convenient.",
            ],
            "followups": [
                "Tested on cellular, Wi-Fi calling, and Voice Memos—definitely the earbuds' mic, not my signal.",
                "Toggling ANC, transparency, and off made virtually zero difference to wind noise.",
                "Now I automatically yank them out and grab my phone whenever an important call rings.",
                "Really a shame, because everything else makes them great for commuting.",
                "A coworker tested another pair on the same sidewalk and sounded twice as clear.",
                "Hopefully a future firmware update tunes down the aggressive voice clipping.",
            ],
        },
    },
    "build_quality": {
        "zh": {
            "titles_neg": [
                "充电盒盖子松垮晃动，塑料感太廉价",
                "做工粗糙像地摊货，合模线都能摸出来",
                "才用两周转轴就吱嘎作响，真怕掰断",
                "盖子磁吸太弱，放包里自己弹开",
                "外壳极其容易刮花，用三天全是划痕",
                "轻得像空壳塑料玩具，质感很差",
                "左右耳接缝不齐，还有一点点毛刺",
                "虽然便宜但做工实在有点过分粗糙",
                "轻轻一晃盖子就咔哒咔哒响",
                "摔了一下地毯转轴就歪了，太脆",
            ],
            "titles_mid": [
                "确实轻巧便宜，但充电盒塑料感挺重",
                "盖子略微有点松动，看在价格份上能忍",
                "外壳不太耐刮，建议自己配个保护套",
                "做工符合二十多刀预期，别指望高级感",
                "用着还行，就是盒子开合手感偏松散",
                "便宜轻便但质感一般，当备用机刚好",
            ],
            "scenarios": [
                "刚拆开包装把充电仓拿在手里的那一刻，我心里就咯噔了一下，",
                "平时随手把充电盒丢在双肩包外侧口袋里，跟纸巾和卡包放一块，",
                "单手大拇指推开充电盒盖子拿耳机，算是最日常不过的动作，",
                "凑近灯光仔细看了一下耳机本体和充电仓的边缘细节，",
                "上周末从沙发上不小心滑落到铺着地毯的地板上，高度也就四十厘米，",
                "才正常揣在卫衣兜里用了不到一个星期，根本没跟钥匙混放，",
                "习惯性把充电盒捏在手里转着玩，稍微左右晃了晃上盖，",
                "开完会往回放耳机，对准充电槽轻轻放进去准备合盖，",
                "拿它跟我之前买过的另一副四十刀耳机摆在桌上做对比，",
                "晚上摸黑把 Type-C 充电线插进盒子底部接口时，",
            ],
            "symptoms_neg": [
                "整个充电盒轻飘飘的像十块钱的廉价塑料玩具，壳壁按下去甚至还有点发软塌陷。",
                "盒盖转轴松垮得离谱，合上状态下用手指轻轻一拨就能左右晃动两三毫米，还咔哒咔哒响。",
                "合盖磁吸力弱得可怜，放进背包稍微颠簸一下盖子就自己弹开了，耳机直接滚得满包都是。",
                "耳机柄和腔体交界处的合模线特别明显，用指甲划过去居然能感觉到一圈粗糙的小毛刺。",
                "外壳那种亮面塑料简直是刮痕收集器，才用了五天表面就密密麻麻全是细微划痕和指纹。",
                "开合盖子时转轴发出干涩的吱嘎声，阻尼感几乎为零，感觉稍微用点力就能整个掰断。",
                "有一次从不高的沙发滑落到地毯上，盖子居然直接歪了一点，现在合上后左右缝隙一宽一窄。",
                "底部的 Type-C 充电口开孔偏歪，插数据线时紧得要命而且拔出来还能看到接口在微微晃。",
                "充电仓里的耳机槽磁吸也不稳，开盖倒扣轻轻抖两下耳机就掉出来了，品控真堪忧。",
                "敲一下外壳那种空洞的塑料声特别明显，哪怕卖${price}，这个品控和模具精度也显得太敷衍。",
            ],
            "symptoms_mid": [
                "充电盒整体塑料感比较明显，拿在手里略显轻薄，但好在结构目前还算完整没出故障。",
                "上盖转轴有轻微的左右旷量，刻意去晃会响，不过正常单手开合倒是没啥大问题。",
                "外壳材质稍微有点容易沾指纹和留细划痕，对颜值有要求的最好花几块钱套个硅胶壳。",
                "耳机细节接缝凑近看略显粗糙，达不到精致的水准，但毕竟只有${price}，倒也算一分钱一分货。",
                "合盖磁吸不算特别紧实，丢进杂物多的包里时我都会特意放进独立小隔层里。",
                "虽然谈不上什么金属质感，但胜在重量确实轻，日常拿来当消耗品或备用机能接受。",
            ],
            "followups": [
                "明白 ${price} 不能奢求旗舰级做工，但至少转轴别松到像随时散架吧，太影响耐用性了。",
                "现在连去网上买个专用硅胶保护套都不太好找，只能拿个小绒布袋先装起来防刮防弹开。",
                "按这个转轴松动的速度，我很怀疑它能不能安稳撑过半年而不裂开。",
                "其实用料稍微厚实个两克、把铰链做紧一点，整机观感就能提升一个档次，可惜厂家太省料了。",
                "如果只是临时应急用一两个月倒无所谓，想买来耐用一两年的话真不建议选这个模具。",
                "顺便一提，盒子上的磨砂/亮面漆层边角已经开始有点发白掉色，显得非常廉价。",
            ],
        },
        "en": {
            "titles_neg": [
                "Flimsy plastic case with a wobbly lid hinge",
                "Feels like a cheap $5 toy right out of the box",
                "Lid pops open inside my backpack on its own",
                "Scratched up within days and rough seam lines",
                "Hinge already creaks and feels ready to snap",
                "Weak magnets and sloppy molding quality",
                "Very plasticky and fragile charging case",
                "Rattling lid and crooked USB-C cutout",
                "Cheap build even for a budget pair",
                "Scuffs insanely fast—poor material choice",
            ],
            "titles_mid": [
                "Super light and cheap, though the case feels plasticky",
                "Lid has a bit of wiggle—fine for $30",
                "Scratches easily, definitely get a silicone sleeve",
                "Budget build quality matches the budget price",
                "Great everyday value, flimsy-feeling hinge",
                "Nothing fancy in build, gets the job done",
            ],
            "scenarios": [
                "The second I pulled the charging case out of the box, ",
                "Keeping the case loose in my hoodie pocket for less than a week with no keys, ",
                "Simply flipping the lid open one-handed on my commute, ",
                "Looking closely at the earbud stems under my desk lamp, ",
                "After just normal everyday carry between my desk and gym bag, ",
                "Tossing the case into the side pocket of my backpack for work, ",
                "Setting the case down next to another budget pair on my table, ",
                "Plugging a standard USB-C charging cable into the bottom port at night, ",
                "Giving the closed charging case a gentle tap between my fingers, ",
                "Dropping the earbuds back into the charging slots after a meeting, ",
            ],
            "symptoms_neg": [
                "the hollow, paper-thin plastic felt like a disposable dollar-store toy and even flexes when squeezed.",
                "the lid hinge is super loose and rattles side to side a couple of millimeters even when closed.",
                "the magnets are so weak the lid pops open inside my bag and dumps the earbuds everywhere.",
                "you can literally feel sharp molding seams along the stems and the USB-C cutout sits slightly crooked.",
                "the glossy plastic picked up dozens of fine scratches within four days and looks permanently scuffed.",
                "the hinge already creaks loudly and sits slightly misaligned—it feels like it will snap inside a month.",
                "the magnets holding the buds inside the wells are feeble; tilting the open case shakes them right out.",
                "even a tiny slip onto carpeted flooring knocked the lid slightly off-center with an uneven gap.",
                "the finish around the edges is already showing faint wear and smudgy fingerprints everywhere.",
                "the whole shell makes a cheap hollow rattle whenever you walk with it in your pocket.",
            ],
            "symptoms_mid": [
                "the case definitely feels lightweight and plasticky, though it has held up okay so far.",
                "there is a slight rattle in the hinge if you wiggle it, nothing catastrophic during normal opening.",
                "the finish marks up pretty fast, so tossing a cheap pouch around it helps keep it tidy.",
                "seams are a little rough up close, which is honestly expected at this ${price} price point.",
                "the lid magnet is on the softer side, so I tuck it into a dedicated zipper pocket.",
                "it certainly will not win any durability awards, yet it works fine as a cheap backup.",
            ],
            "followups": [
                "I know it is only ${price}, yet I have owned other $30 buds with way sturdier hinges.",
                "I doubt this case will survive six months of normal pocket carry without cracking.",
                "Even a slightly thicker shell and tighter hinge pin would make a huge difference.",
                "Keeping it inside a small drawstring pouch now just so the lid stops popping open.",
                "Fine if you treat them gently at a desk, not great for tossing loosely into a backpack.",
                "Could not even find a fitted silicone case online for this shape, which makes it worse.",
            ],
        },
    },
    "anc_noise": {
        "zh": {
            "titles_neg": [
                "降噪几乎无效，还有明显的电流底噪",
                "开了降噪只剩嘶嘶声，不如不开",
                "挂羊头卖狗肉，这也能叫主动降噪？",
                "安静环境下沙沙底噪太吵人了",
                "地铁里开强降噪照样吵得听不清歌",
                "左耳持续有滋滋电流声，听得脑仁疼",
                "通透模式全是电子白噪音，降噪也形同虚设",
                "所谓的ANC只是多了层闷响和底噪",
                "不开音乐根本没法开降噪，底噪巨明显",
                "物理隔音都比这降噪强，宣传太夸大",
            ],
            "titles_mid": [
                "便宜轻巧，但降噪效果非常微弱",
                "能压掉一点点低频，安静时有轻微底噪",
                "当普通蓝牙耳机挺好，别冲着降噪买",
                "降噪只能算聊胜于无，胜在价格便宜",
                "图书馆里有轻微沙沙声，播歌能盖住",
                "切到降噪模式差别不大，也就图个心理安慰",
            ],
            "scenarios": [
                "坐早高峰地铁时兴奋地长按耳机切到主动降噪模式，期待世界瞬间安静，",
                "晚上在安静的书房里写报告，没放音乐只想开降噪挡掉窗外一点空调外机声，",
                "在写字楼工位上戴着它，本来想过滤掉周围同事的说话声和键盘敲击声，",
                "周末坐公交车去市区，引擎轰鸣声和报站声本来就挺明显，",
                "戴着它反复在“降噪开 / 关闭 / 通透”三个模式之间来回切换对比，",
                "在图书馆自习室听轻音乐和钢琴曲，音量开得很轻大概只有 25%，",
                "坐飞机起飞前戴上想压一压客舱里的低频发动机轰鸣，",
                "睡前听安静的播客或有声书，每当主播说话停顿的间隙，",
                "去咖啡馆赶项目，旁边磨豆机和背景轻音乐不算特别震耳，",
                "刚拿到手先不连音乐，单纯站在客厅打开降噪测试底噪控制，",
            ],
            "symptoms_neg": [
                "结果来回切了三遍我甚至怀疑没切成功，周围环境噪音几乎原封不动钻进耳朵，纯靠硅胶塞物理堵着。",
                "更要命的是只要一开降噪，两只耳机里立刻出现持续的嘶嘶电流底噪，像老式收音机没调准频道一样。",
                "左耳的滋滋底噪比右耳还明显，在安静一点的间隙根本没法纯开降噪，吵得人心里直烦躁。",
                "降噪打开后反而把中高频的人声和杂音衬托得更尖锐刺耳，声音还变得发闷，还不如干脆关掉降噪。",
                "详情页吹什么 -42dB 深度降噪，我实际体感顶多也就削弱了 15% 左右，连低频风扇声都压不干净。",
                "只要稍微遇到路面颠簸或大幅度走动，降噪麦克风还会突然噗噗噗爆音一下，吓人一跳。",
                "切到通透模式更是灾难，全是失真的电子白噪音，连自己呼吸声和衣服摩擦声都被放大得很难听。",
                "一到播放停顿或安静的间隙，那层沙沙的底噪清晰得让人抓狂，必须把音量调到 70% 以上才能盖住。",
                "开完降噪后低频音质明显发散浑浊，而且一遇到轻微风吹就会产生呼啸的共振声。",
                "说白了这就是一副普通耳机硬凑了个 ANC 开关当卖点，实际降噪能力基本等于零。",
            ],
            "symptoms_mid": [
                "客观说降噪幅度比较有限，大概能压掉一点点持续的空调或风扇低频声，但地铁轰鸣和人声基本挡不住。",
                "安静环境下不放歌时能听到轻微的嘶嘶底噪，不过只要把音乐或播客打开到 40% 音量就能盖过去。",
                "在降噪开和关之间切换能听出一点差别，但远没有详情页写的那么夸张，只能算入门级心理安慰。",
                "当成一副单纯的便宜真无线耳机来用其实还不错，如果主要诉求是深度静音那肯定会失望。",
                "车厢里偶尔过坑洼路面降噪会轻微抖动一下，日常平路和室内工位倒是还算稳。",
                "通透模式略有一点点底噪和电子味，临时听个报站够用，不太适合一直开着跟人聊天。",
            ],
            "followups": [
                "专门换了最紧的大号耳塞确保气密性，也试过重置耳机，降噪微弱和底噪的问题一点没改善。",
                "我现在干脆把 ANC 彻底关掉当普通蓝牙耳机用，反而听着更干净、省电还舒服点。",
                "以前用过真正有 ANC 的耳机，对比之下这副的降噪水平简直像玩具，宣传参数水分太大。",
                "如果你只是在安静房间听个响、不介意有没有降噪，${price} 勉强能买；冲着 ANC 来的千万别碰。",
                "试过在 App 里把降噪档位调到轻度，底噪确实小了点，但那就真跟没开完全一样了。",
                "真心建议品牌把成本省下来好好调音，别为了挂个 ANC 标签搞出一堆底噪。",
            ],
        },
        "en": {
            "titles_neg": [
                "ANC barely works and adds constant static hiss",
                "Louder hissing noise with ANC on than off",
                "Gimmick noise cancellation—pure marketing hype",
                "Left bud buzzes constantly whenever ANC is enabled",
                "Basically passive seal only, zero real ANC",
                "Cannot use ANC quietly because of the white noise",
                "Sounds worse with noise cancellation switched on",
                "Distracting background static ruins quiet podcasts",
                "Misleading -42dB ANC claim",
                "Just cheap earbuds with a noisy ANC toggle",
            ],
            "titles_mid": [
                "Light and cheap, but ANC is very weak",
                "Cuts a tiny bit of fan hum, slight hiss in silence",
                "Treat these as regular buds, not true ANC",
                "Mild noise reduction—mostly for the price tag",
                "Barely noticeable ANC, okay for casual listening",
                "Faint static in quiet rooms, hidden once music plays",
            ],
            "scenarios": [
                "Flipping ANC on during my morning subway commute expecting a noticeable drop in rumble, ",
                "Sitting in a quiet study room at night with no music playing, just trying to mute my AC unit, ",
                "Toggling repeatedly between ANC On, Off, and Transparency at my office desk, ",
                "Listening to quiet acoustic piano tracks and podcasts at 25% volume, ",
                "Wearing them on a bumpy city bus ride into downtown, ",
                "Trying them right out of the box in my living room before even starting Spotify, ",
                "Working from a neighborhood cafe hoping to dial down the espresso machine hum, ",
                "Putting them on before bed to block out distant street traffic, ",
                "Checking the noise-cancelling modes in a library right beside an air vent, ",
                "Testing them during an afternoon walk with mild wind and road noise, ",
            ],
            "symptoms_neg": [
                "I honestly could not tell if it was even on—ambient noise pours right through with only passive tip blocking.",
                "enabling ANC immediately introduces a steady hissing static like an untuned radio.",
                "the left bud emits an annoying electronic buzz in silence that makes reading or focusing impossible.",
                "the claimed -42dB rating is wildly exaggerated; it barely dents a desk fan and pops on sudden bumps.",
                "transparency mode sounds harsh and artificial, amplifying rustling clothes into loud white noise.",
                "between podcast sentences the background hiss is so noticeable I have to crank volume past 65% to hide it.",
                "turning ANC on actually makes bass sound bloated and muddy while letting voices pass straight through.",
                "even a gentle breeze creates a weird whistling feedback resonance inside the ear cups.",
                "I had to double-check the voice prompt three times because switching ANC on changed virtually nothing.",
                "the hiss is louder than the quiet room itself—honestly better off disabling ANC completely.",
            ],
            "symptoms_mid": [
                "it softens steady low-end hum like a fan or AC slightly, though subway rumble and voices still come through.",
                "there is a faint hiss in a dead-quiet room, which fades away once music plays at normal volume.",
                "as simple ${price} earbuds they are fine, just do not buy them expecting real flight-grade ANC.",
                "the gap between ANC on and off is pretty subtle—definitely entry-level attenuation.",
                "transparency mode sounds a bit electronic, usable for quick chats or hearing announcements.",
                "it takes the sharpest edge off background hum, which is probably all you can expect at this price.",
            ],
            "followups": [
                "Checked the ear-tip seal with the largest tips and reset the buds; the hiss stayed put.",
                "I just leave ANC switched off now so the audio sounds cleaner and battery lasts longer.",
                "If noise cancelling is your top priority, spend a bit more and skip these.",
                "Lowering ANC intensity reduced the hiss slightly, yet also made it indistinguishable from off.",
                "I wish they had skipped the noisy ANC circuitry altogether and focused on cleaner audio.",
                "Having owned real ANC buds before, calling this deep noise cancellation feels like a stretch.",
            ],
        },
    },
}

# ---------------------------------------------------------------------------
# Substantive praise banks (4 signature SKU strengths + secondary sound_quality)
# ---------------------------------------------------------------------------

PRAISE_BANKS: dict[str, dict[str, Any]] = {
    "anc_performance": {
        "zh": {
            "titles": [
                "降噪效果惊艳，早高峰地铁瞬间安静",
                "这个价位降噪真的能打，性价比拉满",
                "出差坐飞机救星，引擎轰鸣压得死死的",
                "办公室屏蔽噪音神器，专注力直接提升",
                "冲着降噪买的，实测完全超出预期",
                "一开ANC世界清净了，低频消得太干净",
                "同价位降噪天花板级别的体验",
                "地铁通勤党狂喜，不用再开大音量护耳",
            ],
            "scenarios": [
                "每天早晚坐地铁一号线上下班，车厢里平时吵得连歌都听不清，",
                "上周飞了趟跨省出差航班，特意选了靠机翼发动机旁边的位置，",
                "我们公司是全开放式大通间，周围天天有人敲机械键盘和讨论需求，",
                "周末习惯去商圈里的星巴克写代码看书，背景音乐和人声特别杂，",
                "家里临街晚上偶尔有大货车经过，平时写东西很容易被打断思路，",
                "坐高铁二等座赶回老家，车厢里广播声和小朋友聊天声此起彼伏，",
                "在图书馆老楼自习，头顶中央空调和老式风扇一直嗡嗡响，",
                "平时去健身房器械区，馆里动感单车那边的音响总是震天响，",
            ],
            "praises": [
                "打开 {name} 的深度降噪那一秒整个世界真的瞬间安静下来，低频轰鸣至少压掉了八成以上。",
                "周围的持续轰鸣声直接变成极轻的背景底色，我现在音量开到 35% 就能听清所有细节，特别护耳。",
                "烦人的低频嗡鸣和环境杂音过滤得非常干净，戴着休息或干活完全不容易被吵醒打断。",
                "空调声、风扇声和背景低频基本彻底消失，远处的说话声也变得闷闷的轻了很多，专注度高了一大截。",
                "关键是它的降噪非常自然，不像以前用过的便宜耳机那样有刺耳的沙沙底噪或闷头感。",
                "哪怕跟朋友两百刀的旗舰耳机同场对比，在低频降噪这块居然能打个七八成水准，太值了。",
                "通透模式调得也很自然，过马路或者在便利店结账时切过去不用摘耳机就能听清人声。",
                "四周的嘈杂底噪一开降噪就被摁了下去，再配上一点轻音乐，沉浸感直接拉满。",
            ],
            "extras": [
                "而且连着 App 还能根据场景切换通勤、室内和户外几档降噪，调节起来很顺手。",
                "音质方面低频也有弹性，中高频人声清晰，听流行和播客都很舒服。",
                "触控切换降噪模式反应挺灵敏，长按两秒就能切，提示音也很柔和不吓人。",
                "在 ${price} 这个价位能买到这种程度的降噪，我觉得已经没什么好挑剔的了。",
                "平时出差就靠它隔离旅途噪音，下飞机整个人精神都好了不少。",
                "晚上写方案不放歌只开降噪也很舒服，终于能拥有一个安静的小空间。",
            ],
            "mid_leads": [
                "先夸一句，{name} 的主动降噪确实非常强，早高峰地铁和空调低频能压掉一大半，",
                "不得不说降噪效果在这个价位真的很能打，办公室戴上瞬间清净很多，",
                "冲着降噪买的，实际隔音表现也确实没让我失望，飞机引擎声过滤得很干净，",
                "降噪体验绝对值回一半票价，不用开很大音量就能听清播客，",
                "通透和降噪切换都很自然，室内底噪控制得也不错，",
                "作为 ${price} 的耳机，它的低频消噪实力确实让我挺惊喜的，",
            ],
        },
        "en": {
            "titles": [
                "Noise cancellation is shockingly good for $60",
                "Instant quiet on my loud morning subway ride",
                "Saved my sanity on a four-hour flight",
                "Best budget ANC I have tried so far",
                "Blocks open-office chatter and fan hum effortlessly",
                "Quiet world at the press of a button",
                "Impressive low-end blocking without harsh hiss",
                "Finally can listen to podcasts at low volume",
            ],
            "scenarios": [
                "My daily subway line gets insanely loud during rush hour. ",
                "I sat right next to the wing on a cross-country flight last week. ",
                "I work from a noisy open-plan office full of mechanical keyboards. ",
                "I study at a packed downtown coffee shop almost every weekend. ",
                "I ride a loud commuter train home after work every evening. ",
                "My apartment faces a busy street with constant evening traffic. ",
                "My gym blasts loud speakers across the entire weight room. ",
                "I read in a library with an old rattling HVAC unit overhead. ",
            ],
            "praises": [
                "Flipping ANC on immediately wipes out around 80% of the low-end rumble—I barely need 35% volume now.",
                "Steady background drone melts into a soft whisper so I can actually focus or nap in peace.",
                "It completely erases AC hum and pushes surrounding chatter way into the distance.",
                "Best of all, there is no annoying white-noise hiss or harsh cabin pressure when it kicks in.",
                "Transparency mode sounds natural too, so ordering coffee without pulling them out is effortless.",
                "Switching ANC on creates an instant calm bubble that makes long work blocks fly by.",
                "I used to crank my old buds past 70% volume just to hear dialogue; now 40% is plenty.",
                "The ambient noise drops so sharply that I can even wear them silently just to read.",
            ],
            "extras": [
                "The companion app lets you dial between commute and indoor ANC levels smoothly.",
                "Music sounds punchy and clean on top of the isolation.",
                "Honestly gets surprisingly close to flagships costing three times as much.",
                "The long-press toggle responds fast with a subtle chime.",
                "My ears feel way less fatigued at the end of the day now that I listen quieter.",
                "Switching between ANC and transparency while crossing streets is super seamless.",
            ],
            "mid_leads": [
                "Credit where it is due—the ANC on the {name} is genuinely impressive for ${price}, ",
                "Noise cancellation really shines here and quiets down train rumble fast, ",
                "I love how effectively these mute my office AC and fan noise, ",
                "The ANC easily competes with pricier earbuds, ",
                "For blocking low-frequency drone, the {name} performs remarkably well, ",
                "Transparency and ANC both feel genuinely refined at this price point, ",
            ],
        },
    },
    "value_for_money": {
        "zh": {
            "titles": [
                "不到四十刀这配置，性价比真的绝了",
                "学生党闭眼入，花小钱办大事",
                "价格亲民但音质和功能都很越级",
                "买来当主力也够格，太值这个价了",
                "同价位挑不出第二个这么香的",
                "三十九刀买到这种体验，还要啥自行车",
                "给家里人也囤了一副，物超所值",
                "预算有限时的宝藏降噪耳机",
            ],
            "scenarios": [
                "作为一个预算有限的学生党，一直想找副 ${price} 以内能兼顾听歌和降噪的耳机，",
                "之前那副上千块的耳机弄丢太肉疼，干脆买副平价的 {name} 丢了也不心疼，",
                "给爸妈挑日常散步听戏、刷短视频的耳机，不想买太贵又怕买到杂牌垃圾，",
                "平时健身房撸铁和户外通勤磨损大，打算找副高性价比的替换装，",
                "趁着 {platform} 打折三十多刀拿下，本来只当个应急备用品，",
                "帮办公室实习生推荐入门级降噪耳机，我自己先买了一副测，",
                "家里和公司来回背耳机老忘带，就在工位常备了一副 {name}，",
                "在 {platform} 筛了一整晚四十刀以下的评价，最后挑中了这款，",
            ],
            "praises": [
                "没想到才 ${price} 的 {name}，从音质调校、降噪能力到续航表现全都在线，完全不像入门价位的东西。",
                "低音有力度不轰头，人声听着也挺清亮，日常听流行歌、播客和刷剧完全能打。",
                "连无线充电、多档降噪和 IPX 防水这些平时七八十刀才给的配置都配齐了，堆料非常实在。",
                "实测综合体验起码能做到一百多刀品牌款的七八成，但价格只要三分之一，性价比无敌。",
                "拿来日常通勤、健身出汗、丢包里随便造都不心疼，实用性直接拉满。",
                "佩戴也挺稳当，充一次电能用好几天，对普通用户来说该有的功能一个不落。",
                "配件给得也大方，三套硅胶耳帽加编织充电线，包装也挺规整，完全没有廉价感。",
                "在这个价位段能做到音质不刺耳、降噪真有效、续航不虚标，真的很难得。",
            ],
            "extras": [
                "比我去年花六十多刀买的某网红品牌还要顺手不少。",
                "哪怕以后真不小心弄丢一只，再买一副也不会觉得肉痛。",
                "如果赶上平台再给个几刀优惠券，简直就是白捡一样划算。",
                "对于不追求发烧 Hi-Fi 的大多数人来说，花这点钱真的够了。",
                "爸妈用着也说声音清楚操作简单，已经催我再帮亲戚下单两副。",
                "日常听歌、看网课、健身三不误，算是真正的平价水桶机。",
            ],
            "mid_leads": [
                "客观来说 {name} 的性价比确实很高，${price} 给的配置和音质都很实在，",
                "先说优点，不到四十刀能做到这个听感和降噪水准已经挺值的，",
                "花小钱办大事这点没得黑，平时听歌的音质和续航都超出价位预期，",
                "价格非常友好，作为平价入门款各方面配置都挺齐全，",
                "冲着性价比买的，音质和佩戴确实对得起 ${price}，",
                "三十多刀能带降噪和无线充电，硬件诚意确实够足，",
            ],
        },
        "en": {
            "titles": [
                "Unbeatable bang for the buck under $40",
                "Punches way above its $39.99 price tag",
                "Best budget daily drivers I have owned",
                "Why spend $200 when these sound this good?",
                "Loaded with features for the price",
                "Fantastic value for students and commuters",
                "Bought a second pair—worth every penny",
                "Tough to beat this feature set at $40",
            ],
            "scenarios": [
                "After losing an expensive pair of earbuds, I refused to spend another $200. ",
                "I was shopping on a tight student budget for my first pair of ANC earbuds. ",
                "I needed an affordable gym and commute pair I would not panic about dropping. ",
                "I grabbed these during a sale just to keep in my office desk drawer. ",
                "I compared nearly every pair under $40 on {platform} before picking these. ",
                "I wanted an easy-to-use set for my parents to listen to news and music on walks. ",
                "I kept forgetting my main earbuds between home and work, so I bought a spare pair. ",
                "I figured at ${price} I would get bare-bones sound, so my expectations were modest. ",
            ],
            "praises": [
                "The {name} delivers punchy bass, clean vocals, and real ANC at a fraction of flagship prices.",
                "You even get decent battery life, water resistance, and solid comfort for just ${price}.",
                "They give me roughly 80% of my old $200 earbuds' experience for a fifth of the cost.",
                "The packaging, extra ear tips, and USB-C cable feel thoughtful rather than bare-bones.",
                "They honestly outperform a $70 name-brand set I bought two years ago.",
                "For everyday playlists, podcasts, and study sessions, nothing feels cheaply cut back.",
                "Wireless charging, touch controls, and solid tuning all landed in one sub-$40 package.",
                "If I ever misplace one bud on a trip, replacing them will not sting at all.",
            ],
            "extras": [
                "Ideal for everyday podcasts, playlists, and tossing in a gym bag worry-free.",
                "Picked up a second pair for my brother right after testing mine.",
                "Hard to beat the feature-to-dollar ratio here.",
                "For anyone not chasing audiophile perfection, this is the sweet spot.",
                "My parents figured them out in two minutes and love how clear they sound.",
                "Catch them with a coupon and they feel like an absolute steal.",
            ],
            "mid_leads": [
                "For ${price}, the value and sound quality on the {name} are hard to argue with, ",
                "The price-to-performance ratio is awesome on paper and in sound, ",
                "I really like the sound signature and features for under forty bucks, ",
                "Definitely great value for the money in terms of audio and comfort, ",
                "You really do get a generous bundle of features for ${price}, ",
                "The tuning and everyday specs easily beat most budget rivals, ",
            ],
        },
    },
    "design_and_battery": {
        "zh": {
            "titles": [
                "颜值太绝了，续航还特别抗打！",
                "磨砂质感高级，充一次电能用一整周",
                "一眼心动的外观，电量也超级省心",
                "好看又耐用，充电仓小巧像粉饼盒",
                "配色太温柔了，续航实测超级稳",
                "颜值党狂喜，出门出差完全没电量焦虑",
                "设计很有质感，而且真的太省电了",
                "闺蜜见了都要链接，还特别抗造续航久",
            ],
            "scenarios": [
                "买数码产品我向来是颜控，刷 {platform} 一眼就被 {name} 的配色吸引住了，",
                "平时经常出差一走就是四五天，特别讨厌包里塞一堆充电线，",
                "每天在办公室桌面上摆着，充电仓就像个精致的小配饰一样，",
                "我属于经常忘记给耳机充电的健忘星人，以前老出门才发现没电，",
                "买来搭配日常通勤包和浅色系穿搭，实物比详情页图片还要好看，",
                "连续两周每天通勤加午休听歌大概三个小时，想实测一下它的电量，",
                "周末跟朋友短途自驾游三天，干脆连充电线都没往行李箱里装，",
                "之前用过好几款续航尿崩的耳机，这次特意挑了电池容量大的 {name}，",
            ],
            "praises": [
                "实物是那种细腻的亲肤磨砂质感，完全不沾指纹，淡雅的配色高级得像百来刀的轻奢款。",
                "更惊喜的是续航超级扎实，单次开降噪稳稳撑 7 小时以上，配合充电仓我一周充一次电就够了。",
                "充电盒圆润小巧，握在手里像一颗鹅卵石，开盖阻尼顺滑得像解压玩具，带出去好几个同事问链接。",
                "三天短途出差全程没带线，每天听歌四五个小时回来充电仓居然还剩一半电，彻底治好了我的电量焦虑。",
                "耳机上还有一圈细微的金属拉丝点缀，戴在耳朵上既显精致又不会显得傻大粗。",
                "就算连续刷一下午网课加晚自习，耳机电量也只掉了一半多点，放回仓里补电速度还特别快。",
                "颜值和实力居然能同时在线，指示灯设计得很克制柔和，晚上充电也不会像跑马灯一样刺眼。",
                "放包里跟其他东西摩擦了一阵子，磨砂外壳依然干干净净，既好看又耐脏耐用。",
            ],
            "extras": [
                "听流行音乐和轻音乐的音质也很柔和耐听，日常放松非常舒服。",
                "磁吸开合清脆利落，单手盲操完全没压力。",
                "连着蓝牙看剧也挺稳，目前没遇到什么乱七八糟的小毛病。",
                "冲这个外观和超长待机，买回来每天看着心情都很好。",
                "Type-C 接口通用方便，偶尔充十分钟就能应急听好几个小时。",
                "强烈推荐给同样既看重颜值又懒得天天充电的朋友。",
            ],
            "mid_leads": [
                "首先 {name} 的颜值和续航真的没话说，磨砂手感超高级，一周充一次电太省心了，",
                "外观确实长在我的审美点上，而且电池特别耐用，单次能听六七个小时，",
                "冲着高颜值和长续航买的，这两点实物完全符合预期，同事都夸好看，",
                "充电仓质感很棒还不沾指纹，续航表现也相当扎实，",
                "耳机本体精致轻巧、电量也非常抗打，日常听歌很满意，",
                "必须夸一下外观设计和电池续航，确实是同价位里很出挑的组合，",
            ],
        },
        "en": {
            "titles": [
                "Gorgeous matte finish and marathon battery life",
                "Looks way pricier than $50—lasts all week",
                "Sleek design plus zero battery anxiety",
                "Stylish, fingerprint-free, and refuses to die",
                "My coworkers keep asking what brand these are",
                "Chic pebble case and truly impressive runtime",
                "Best-looking earbuds in this price range",
                "Went a whole trip without packing a charger",
            ],
            "scenarios": [
                "I always care about aesthetics, and the minimalist finish on the {name} caught my eye right away. ",
                "I took a four-day weekend trip and intentionally left the charging cable at home. ",
                "I am terrible at remembering to plug in my earbuds every night. ",
                "I use them around three hours a day for commuting and desk playlists. ",
                "Pulling the compact pebble-shaped case out at the office always feels nice. ",
                "I was tired of bulky, glossy cases that pick up smudges immediately. ",
            ],
            "praises": [
                "The soft-touch matte shell resists fingerprints completely and looks like a $150 designer piece.",
                "Battery life is awesome—easily 7+ hours per charge, so I only plug the case in once a week.",
                "They survived a full four-day trip with heavy listening and the case still had juice left.",
                "The subtle metallic accent and smooth hinge feel way more premium than the ${price} price tag.",
                "Even the tiny battery LED stays tasteful and dim instead of blinding you at night.",
                "The compact matte case doubles as a chic little accessory and holds charge for days.",
            ],
            "extras": [
                "Sound is warm and pleasant for everyday playlists too.",
                "Quick top-ups in the case are super handy when you actually do run low.",
                "The matte coating still looks brand new after a month in my tote bag.",
                "Such a rare combo of sleek design and genuinely long runtime.",
                "The crisp magnetic snap of the lid makes them a joy to open one-handed.",
            ],
            "mid_leads": [
                "The {name} looks stunning in person and the battery easily lasts me a full week, ",
                "Huge fan of the sleek matte finish and marathon battery life here, ",
                "Design and battery are both top-notch—it genuinely feels premium, ",
                "I adore the aesthetic and barely ever have to charge the case, ",
                "Style and runtime are the real highlights on the {name}, ",
            ],
        },
    },
    "portability_and_price": {
        "zh": {
            "titles": [
                "轻到几乎无感，才二十九刀真香",
                "放口袋完全不坠，便宜好用的备用神机",
                "轻巧便携不挑耳朵，性价比超高",
                "三十刀不到这么轻，运动通勤太方便了",
                "小巧玲珑，久戴耳朵一点不累",
                "丢了都不心疼的平价轻量耳机",
                "揣牛仔裤小兜刚好，日常听播客绝配",
                "极致轻便，比我之前的旗舰戴着还轻松",
            ],
            "scenarios": [
                "平时出门不喜欢背包，手机、钥匙加耳机全塞裤兜里，所以特别看重小巧轻便，",
                "只是想买副便宜的备用耳机丢在健身包里，跑步和遛狗时随便听个响，",
                "我以前戴几款重型旗舰耳机总是觉得耳朵坠得慌，这次专门挑了最轻的 {name}，",
                "花了不到三十刀买来放床头睡前听播客和有声书，",
                "经常丢三落四，今年已经弄丢两副贵价耳机了，决定彻底转投平价阵营，",
                "夏天穿轻薄短裤出门，太大太重的充电仓放兜里一走路就晃得难受，",
                "平时每天戴着听四五个小时网课和有声小说，只求耳朵舒服、价格实惠，",
                "给家里正在上初中的弟弟买来听英语听力，预算就卡在三十刀以内，",
            ],
            "praises": [
                "{name} 单耳轻到只有三克多，塞进耳朵里几乎感觉不到重量，连戴两三个小时耳廓完全不酸。",
                "充电盒巴掌心一半大小，薄薄的往牛仔裤零钱袋里一塞就消失了，出门毫无负担。",
                "才 ${price} 的价格真的太香了，日常听歌、听播客、看网课声音清晰顺耳，还要啥自行车。",
                "慢跑和跳绳时因为自重很轻，几乎没有下坠拉扯感，出汗了擦一擦继续用特别省心。",
                "就算哪天一不小心掉在公交车上或者忘在酒店，二十多刀的价格也完全不会心疼到睡不着。",
                "腔体设计得非常小巧圆润，小耳朵戴着也很友好，甚至偶尔靠在枕头上听书都不怎么硌耳。",
                "连接手机挺利索，开盖就能用，作为随身便携的轻量化听音工具简直满分。",
                "不到一杯咖啡配一顿简餐的钱，换来这么轻盈自在的佩戴体验，真的物超所值。",
            ],
            "extras": [
                "音质虽然偏平淡不算发烧，但听人声播客和日常流行歌绰绰有余。",
                "续航日常通勤也能撑好几天，不会一天到晚找插座。",
                "现在我已经把它当成遛狗和夜跑的专属御用耳机了。",
                "买来给小孩学英语或者送长辈听评书也非常合适。",
                "体积小到挂在钥匙扣或者塞进女生的迷你腋下包里都绰绰有余。",
                "真心觉得有时候简单、轻巧、便宜比堆一堆花哨功能实用多了。",
            ],
            "mid_leads": [
                "先肯定一点，{name} 确实超级轻巧，放兜里几乎没存在感，${price} 也真的很便宜，",
                "重量和体积控制得特别好，久戴耳朵不累，价格更是入门级福利，",
                "冲着轻便便宜买的，揣口袋出门毫无负担，这点完全符合预期，",
                "二十九刀能买到这么轻盈小巧的耳机，日常听播客和有声书其实挺香，",
                "单耳轻到无感，而且价格便宜丢了也不心疼，当备用机很合适，",
                "便携性和性价比确实是它最大的亮点，小耳朵戴着非常轻松，",
            ],
        },
        "en": {
            "titles": [
                "Featherlight and tiny—amazing for under $30",
                "Disappears in my pocket and ears",
                "Best cheap backup earbuds to toss in a bag",
                "So light I forget I am wearing them",
                "Compact, affordable, and zero ear fatigue",
                "Tiny pocket-friendly case for $29.99",
                "Super comfy lightweight pair for daily walks",
                "Cheap, airy, and effortless to carry",
            ],
            "scenarios": [
                "I hate carrying a bag and wanted something tiny for my jeans pocket. ",
                "After losing two pricey pairs this year, I wanted a cheap backup for dog walks and gym runs. ",
                "Heavy flagship earbuds always give me ear fatigue during long podcast sessions. ",
                "I was looking for a super compact pair strictly for audiobooks and study lectures under $30. ",
                "I like keeping a spare set clipped inside my small running belt. ",
                "In summer shorts, bulky charging cases bounce around and annoy me all day. ",
                "I needed an inexpensive lightweight pair for my teenager's language-learning apps. ",
                "I listen to audiobooks in bed and needed tiny buds that barely weigh a thing. ",
            ],
            "praises": [
                "The {name} is so featherlight that I genuinely forget they are in my ears after two hours.",
                "The slim case slips right into a tiny coin pocket without creating a bulky lump.",
                "At ${price}, they are an effortless grab for podcasts, YouTube, and casual playlists.",
                "Because they weigh almost nothing, they stay put while jogging and never tug on my ears.",
                "Even if I leave them on a plane or in a locker, I will not lose sleep over twenty-nine bucks.",
                "The tiny rounded shells sit comfortably even in smaller ears without any heavy pressure.",
                "They slide right out of my pocket and pair right away—zero bulk, zero fuss.",
                "For under thirty dollars, the sheer portability and comfort beat buds twice the weight.",
            ],
            "extras": [
                "Pairing was quick and audio is totally clear for voices and casual listening.",
                "Even small ears will appreciate how compact the shells are.",
                "Simple, lightweight, and inexpensive—exactly what I wanted.",
                "Great spare set for travel, workouts, or kids' study audio.",
                "Fits effortlessly into even a tiny mini-bag alongside keys and lip balm.",
                "Battery holds up fine across several days of casual walks and commutes.",
            ],
            "mid_leads": [
                "I love how featherlight and pocket-friendly the {name} is for only ${price}, ",
                "The compact size and low price are definitely the winning points here, ",
                "They barely weigh anything and vanish in my pocket, ",
                "Super cheap and effortless to wear for hours, ",
                "Portability and affordability are tough to beat on the {name}, ",
                "As a tiny $30 grab-and-go pair they feel wonderfully light, ",
            ],
        },
    },
    "sound_quality": {
        "zh": {
            "titles": [
                "音质调校挺均衡，听人声很舒服",
                "低音有弹性不浑浊，日常听歌很享受",
                "声场比想象中开阔，耐听不刺耳",
                "调音意外讨喜，听流行和播客一流",
                "三频干净自然，完全对得起价格",
            ],
            "scenarios": [
                "平时听歌口味比较杂，流行、民谣、摇滚和播客都会轮着听，",
                "晚上喜欢安静坐在书桌前听几首无损人声和爵士乐放松一下，",
                "对低频轰头的耳机一向不太感冒，更喜欢干净耐听一点的调音，",
                "每天上下班路上都要听一小时以上的音乐和科技播客，",
                "买来主要就是为了追剧和听歌，对音质还是有一点点小要求的，",
            ],
            "praises": [
                "{name} 的三频比我预想中均衡很多，人声贴耳自然，连着听两个小时也不会觉得刺耳发累。",
                "低频下潜适中、回弹干脆，听节奏感强的歌很有氛围，又不会糊成一片盖住人声。",
                "乐器分离度在这个价位表现挺惊喜的，吉他扫弦和鼓点都能清晰分辨出来。",
                "播客人声还原得很通透，齿音控制得也不错，晚上听有声书特别舒服。",
                "整体声场不算特别窄，看电影和追剧时的临场感挺足，默认调音就已经很好听。",
            ],
            "extras": [
                "对于非专业发烧友来说，这种耐听的调音反而最适合每天长时间使用。",
                "偶尔在播放器里微调一下 EQ，可玩性还挺高的。",
                "配合不错的隔音效果，在户外也能听清很多平时忽略的伴奏细节。",
                "以 ${price} 的价位衡量，这个声音完成度值得点个赞。",
            ],
            "mid_leads": [],
        },
        "en": {
            "titles": [
                "Surprisingly balanced sound for everyday listening",
                "Clean vocals and punchy bass without muddiness",
                "Warm, non-fatiguing tuning I enjoy daily",
                "Audio quality pleasantly exceeded expectations",
                "Crisp, clear tuning for music and podcasts",
                "Pleasantly detailed soundstage for the price",
            ],
            "scenarios": [
                "I listen to a mix of indie, pop, hip-hop, and podcasts every day. ",
                "I usually dislike overly boomy budget earbuds that drown out vocals. ",
                "I tested these out on a few favorite acoustic and jazz tracks after work. ",
                "I spend over an hour every commute rotating between audiobooks and playlists. ",
                "I wanted clean, natural sound for streaming movies and YouTube at night. ",
                "I am not an audiophile, though I can definitely tell when tuning sounds harsh. ",
            ],
            "praises": [
                "The {name} nails a balanced, lively sound with crisp vocals and tight bass.",
                "The low end has nice punch without turning muddy, and highs stay smooth even at higher volume.",
                "Spoken-word podcasts come through clean and natural with zero harsh sibilance.",
                "Instrument separation is genuinely better than I expected—guitars and drums stay distinct.",
                "Vocals sit right up front and stay clear, which makes movies and interviews easy to follow.",
                "The default tuning sounds warm and engaging straight out of the box.",
            ],
            "extras": [
                "Easy to listen to for hours without ear fatigue.",
                "Out of the box the default tuning needs almost no EQ tweaking.",
                "A tiny EQ tweak makes them even livelier for workout tracks.",
                "Very impressive sonic finish considering the ${price} price point.",
            ],
            "mid_leads": [],
        },
    },
}

# 40 distinct short low-information fluff reviews (zh) + 12 (en) -> tagged "general_praise"
ZH_FLUFF: list[tuple[str, str]] = [
    ("不错", "挺不错的，用着顺手，好评。"),
    ("还行", "整体还行，日常听歌够用了。"),
    ("满意", "收到了，用起来还可以，比较满意。"),
    ("好评", "东西收到了，质量看着不错，给个好评。"),
    ("挺好的", "挺好的，跟描述的基本一致，没啥问题。"),
    ("可以", "可以的，这个价格挺划算。"),
    ("物有所值", "用了一两天，感觉物有所值。"),
    ("推荐", "还可以，挺满意的，推荐购买。"),
    ("还不错", "音质听着还不错，日常用够了。"),
    ("很满意", "外观挺好看，用着也方便，很满意。"),
    ("挺满意", "发货挺快，东西也不错，好评支持。"),
    ("够用", "平时随便听个歌看看视频，够用了。"),
    ("挺香", "到手试了一下，挺香的，五分好评。"),
    ("蛮好的", "蛮好的，比想象中顺手一点。"),
    ("值得买", "性价比可以，整体挺满意的。"),
    ("很好用", "连上就能用，挺方便的，给五星。"),
    ("中规中矩", "中规中矩吧，没啥大毛病，挺好。"),
    ("喜欢", "还挺喜欢的，用着不错。"),
    ("不错哦", "包装完好，耳机也能正常用，不错哦。"),
    ("五星好评", "一切正常，懒得多写了，直接五星好评。"),
    ("挺划算", "趁活动买的，挺划算的，满意。"),
    ("很好", "很好，没踩雷，下次有需要再来。"),
    ("挺OK", "整体挺OK的，对得起这个价。"),
    ("挺稳的", "刚试了会儿，挺稳的，好评。"),
    ("赞", "不错不错，给个赞。"),
    ("还可以", "声音挺清楚的，还可以。"),
    ("没毛病", "用了两天没啥毛病，挺好。"),
    ("满意满意", "收到马上试了，效果可以，满意满意。"),
    ("挺顺手", "拿在手里挺顺手，戴着也还行。"),
    ("值了", "这个价位能买到这样，值了。"),
    ("挺实惠", "挺实惠的，给家人买的说不错。"),
    ("不错的选择", "日常通勤随便用用，算不错的选择。"),
    ("挺喜欢", "颜值挺高，试听了一下也还行，挺喜欢。"),
    ("蛮满意", "整体蛮满意的，先给个五星。"),
    ("好用", "挺好用的，操作简单，好评。"),
    ("好评！", "收货很快，东西挺好，好评！"),
    ("挺不错", "挺不错的，用着很舒心。"),
    ("还可以吧", "还可以吧，跟预期差不多，好评。"),
    ("很不错", "试听了一下很不错，值得入手。"),
    ("满意的一次购物", "东西挺好，满意的一次购物。"),
]

EN_FLUFF: list[tuple[str, str]] = [
    ("Good", "Works as expected. Happy with it."),
    ("Nice earbuds", "Pretty nice overall, no issues so far."),
    ("Great!", "Love them, great buy for the price."),
    ("Solid", "Does the job well. Five stars."),
    ("Happy customer", "Arrived fine and sounds decent. Satisfied."),
    ("Decent", "Decent earbuds for everyday use."),
    ("Worth it", "Good value, would buy again."),
    ("Works great", "Paired easily and works great so far."),
    ("Thumbs up", "No complaints here, pretty satisfied."),
    ("Just okay", "Pretty good for what I paid, works fine."),
    ("Very nice", "Nice quality, glad I ordered these."),
    ("Satisfied", "Everything works properly. Good purchase."),
    ("Good enough", "Simple and reliable, good enough for me."),
    ("Love it", "Really like these so far. Would recommend."),
    ("Five stars", "Fast delivery, works great, five stars."),
    ("Nice sound", "Sounds good and fits fine. Happy overall."),
    ("No issues", "Been using them a couple days with no issues."),
    ("Awesome", "Awesome little earbuds. Very pleased."),
    ("Recommended", "Solid buy, definitely worth checking out."),
    ("Great product", "Arrived on time and works just as described."),
    ("Pleasantly surprised", "Better than expected for the cost. Nice!"),
    ("All good", "All good so far, zero complaints."),
    ("Happy with these", "Comfortable enough and plays music fine."),
    ("Nice deal", "Got them on sale and they are totally fine."),
    ("Pretty good", "Pretty good earbuds, does what I need."),
    ("Liked them", "Bought for daily listening, liked them a lot."),
    ("As described", "Matches the listing accurately. Works well."),
    ("Good value", "Can't complain at this price. Works nicely."),
    ("Simple and nice", "Easy setup, sounds fine, happy buyer."),
    ("Super nice", "Cute, handy, and works right away."),
    ("Fine by me", "Nothing fancy, just works fine by me."),
    ("Great gift", "Bought as a gift and they liked it."),
    ("Clean and quick", "Paired in seconds. Good everyday buds."),
    ("Exactly what I needed", "Exactly what I needed for casual listening."),
    ("Neat", "Neat pair of earbuds, glad I grabbed them."),
    ("Very happy", "Very happy with the order. Thanks!"),
    ("Good quality", "Feels decent and sounds clear enough."),
    ("Zero complaints", "Works well out of the box. Zero complaints."),
    ("Nice buy", "Overall a nice buy, satisfied with it."),
    ("Does the trick", "Does the trick for music and videos."),
]


# ---------------------------------------------------------------------------
# Generator helpers
# ---------------------------------------------------------------------------


class ShuffledDeck:
    """Draws items evenly without replacement, reshuffling only when exhausted."""

    def __init__(self, rng: random.Random) -> None:
        self._rng = rng
        self._decks: dict[str, list[Any]] = {}

    def draw(self, key: str, items: list[Any]) -> Any:
        deck = self._decks.get(key)
        if not deck:
            deck = list(items)
            self._rng.shuffle(deck)
            self._decks[key] = deck
        return deck.pop()


def _fmt(text: str, spec: ProductSpec) -> str:
    return text.format(
        name=spec.name,
        brand=spec.brand,
        price=f"{spec.price:.2f}",
        platform=spec.platform,
    )


def _compose_negative(
    spec: ProductSpec,
    aspect: str,
    lang: str,
    deck: ShuffledDeck,
    rng: random.Random,
) -> tuple[str, str]:
    bank = PAIN_BANKS[aspect][lang]
    title = _fmt(deck.draw(f"{aspect}:{lang}:tneg", bank["titles_neg"]), spec)
    opener = _fmt(
        deck.draw(f"open:{lang}", ZH_OPENERS if lang == "zh" else EN_OPENERS), spec
    )
    scenario = _fmt(deck.draw(f"{aspect}:{lang}:scen", bank["scenarios"]), spec)
    symptom = _fmt(deck.draw(f"{aspect}:{lang}:sneg", bank["symptoms_neg"]), spec)
    followup = _fmt(deck.draw(f"{aspect}:{lang}:fol", bank["followups"]), spec)
    verdict = _fmt(
        deck.draw(
            f"vneg:{lang}", ZH_VERDICTS_NEG if lang == "zh" else EN_VERDICTS_NEG
        ),
        spec,
    )
    sep = "" if lang == "zh" else " "
    pattern = rng.randint(0, 2)
    scene_sym = f"{scenario}{symptom}"
    if pattern == 0:
        body = f"{opener}{sep}{scene_sym}{sep}{followup}{sep}{verdict}"
    elif pattern == 1:
        body = f"{scene_sym}{sep}{opener}{sep}{followup}{sep}{verdict}"
    else:
        body = f"{opener}{sep}{scene_sym}{sep}{verdict}{sep}{followup}"
    return title, body


def _compose_neutral(
    spec: ProductSpec,
    aspect: str,
    lang: str,
    deck: ShuffledDeck,
    rng: random.Random,
) -> tuple[str, str]:
    pbank = PAIN_BANKS[aspect][lang]
    gbank = PRAISE_BANKS[spec.signature_praise][lang]
    title = _fmt(deck.draw(f"{aspect}:{lang}:tmid", pbank["titles_mid"]), spec)
    lead = _fmt(
        deck.draw(f"{spec.signature_praise}:{lang}:mlead", gbank["mid_leads"]), spec
    )
    scenario = _fmt(deck.draw(f"{aspect}:{lang}:scen", pbank["scenarios"]), spec)
    symptom = _fmt(deck.draw(f"{aspect}:{lang}:smid", pbank["symptoms_mid"]), spec)
    verdict = _fmt(
        deck.draw(
            f"vmid:{lang}", ZH_VERDICTS_MID if lang == "zh" else EN_VERDICTS_MID
        ),
        spec,
    )
    if lang == "zh":
        bridge = rng.choice(
            [
                "不过实际用下来有个明显槽点：",
                "但用了一阵子还是被一个问题劝退了一半：",
                "唯一不太满意的地方在于，",
                "可惜有个短板比较拖后腿：",
            ]
        )
        body = f"{lead}{bridge}{scenario}{symptom}{verdict}"
    else:
        bridge = rng.choice(["However, one drawback holds it back:", "The catch shows up pretty quickly:", "Still, there is a clear trade-off:"])
        body = f"{lead}which is why I kept them. {bridge} {scenario}{symptom} {verdict}"
    return title, body


def _compose_positive(
    spec: ProductSpec,
    aspect: str,
    lang: str,
    deck: ShuffledDeck,
    rng: random.Random,
) -> tuple[str, str]:
    if aspect == "general_praise":
        pool = ZH_FLUFF if lang == "zh" else EN_FLUFF
        return deck.draw(f"fluff:{lang}", pool)

    gbank = PRAISE_BANKS[aspect][lang]
    title = _fmt(deck.draw(f"{aspect}:{lang}:tpos", gbank["titles"]), spec)
    opener = _fmt(
        deck.draw(f"openp:{lang}", ZH_OPENERS_POS if lang == "zh" else EN_OPENERS_POS),
        spec,
    )
    scenario = _fmt(deck.draw(f"{aspect}:{lang}:scen", gbank["scenarios"]), spec)
    praise = _fmt(deck.draw(f"{aspect}:{lang}:pr", gbank["praises"]), spec)
    extra = _fmt(deck.draw(f"{aspect}:{lang}:ex", gbank["extras"]), spec)
    verdict = _fmt(
        deck.draw(
            f"vpos:{lang}", ZH_VERDICTS_POS if lang == "zh" else EN_VERDICTS_POS
        ),
        spec,
    )
    sep = "" if lang == "zh" else " "
    if rng.random() < 0.6:
        body = f"{opener}{sep}{scenario}{praise}{sep}{extra}{sep}{verdict}"
    else:
        body = f"{scenario}{praise}{sep}{opener}{sep}{extra}{sep}{verdict}"
    return title, body


def _sample_helpful_votes(
    rating: int, aspect: str, rng: random.Random
) -> int:
    if aspect == "general_praise":
        return rng.choices([0, 1, 2], weights=[70, 22, 8])[0]
    r = rng.random()
    if rating in (1, 2):
        if r < 0.35:
            return rng.randint(0, 3)
        if r < 0.78:
            return rng.randint(4, 18)
        if r < 0.94:
            return rng.randint(19, 45)
        return rng.randint(46, 110)
    if rating == 3:
        if r < 0.45:
            return rng.randint(0, 2)
        if r < 0.85:
            return rng.randint(3, 12)
        return rng.randint(13, 30)
    # 4-5★ substantive praise
    if r < 0.50:
        return rng.randint(0, 2)
    if r < 0.85:
        return rng.randint(3, 14)
    return rng.randint(15, 38)


def _build_sku_plan(
    spec: ProductSpec, rng: random.Random
) -> list[tuple[int, str, str]]:
    """Return 110 tuples of (rating, sentiment_bucket, aspect_hint)."""
    r1, r2, r3, r4, r5 = spec.rating_counts
    neg_total = r1 + r2
    mid_total = r3
    pos_total = r4 + r5
    assert neg_total + mid_total + pos_total == REVIEWS_PER_PRODUCT

    minor_aspects = [
        a
        for a in ALL_PAIN_ASPECTS
        if a not in (spec.primary_pain_1, spec.primary_pain_2)
    ]
    rng.shuffle(minor_aspects)

    # Negative aspects: dominant pain1 + pain2 + small realistic noise
    neg_p1 = 23 if neg_total == 50 else 22
    neg_p2 = 20
    neg_minor = neg_total - neg_p1 - neg_p2  # 7
    neg_aspects = (
        [spec.primary_pain_1] * neg_p1
        + [spec.primary_pain_2] * neg_p2
        + [minor_aspects[i % len(minor_aspects)] for i in range(neg_minor)]
    )
    rng.shuffle(neg_aspects)
    neg_ratings = [1] * r1 + [2] * r2
    rng.shuffle(neg_ratings)

    # Neutral aspects (3★): mix praise of strength + complaint on pain point
    mid_p1 = 10
    mid_p2 = 9
    mid_minor = mid_total - mid_p1 - mid_p2  # 3
    mid_aspects = (
        [spec.primary_pain_1] * mid_p1
        + [spec.primary_pain_2] * mid_p2
        + [minor_aspects[(i + 2) % len(minor_aspects)] for i in range(mid_minor)]
    )
    rng.shuffle(mid_aspects)

    # Positive aspects (4-5★): signature praise + fluff ("general_praise") + sound_quality
    pos_fluff = spec.fluff_count
    pos_secondary = 4
    pos_sig = pos_total - pos_fluff - pos_secondary  # 24 or 25
    pos_aspects = (
        [spec.signature_praise] * pos_sig
        + ["general_praise"] * pos_fluff
        + ["sound_quality"] * pos_secondary
    )
    rng.shuffle(pos_aspects)
    pos_ratings = [4] * r4 + [5] * r5
    rng.shuffle(pos_ratings)

    plan: list[tuple[int, str, str]] = []
    plan.extend((r, "neg", a) for r, a in zip(neg_ratings, neg_aspects))
    plan.extend((3, "mid", a) for a in mid_aspects)
    plan.extend((r, "pos", a) for r, a in zip(pos_ratings, pos_aspects))
    return plan


def _assign_languages(
    plan: list[tuple[int, str, str]], en_count: int, rng: random.Random
) -> list[str]:
    """Assign 'en' proportionally across neg/mid/pos using largest-remainder rounding."""
    total = len(plan)
    assert 0 <= en_count <= total
    langs = ["zh"] * total
    buckets: dict[str, list[int]] = defaultdict(list)
    for idx, (_, bucket, _) in enumerate(plan):
        buckets[bucket].append(idx)

    keys = ("neg", "mid", "pos")
    exact = {k: len(buckets[k]) * en_count / total for k in keys}
    quotas = {k: int(exact[k]) for k in keys}
    remainder = en_count - sum(quotas.values())
    order = sorted(keys, key=lambda k: (exact[k] - quotas[k], len(buckets[k])), reverse=True)
    for k in order:
        if remainder <= 0:
            break
        if quotas[k] < len(buckets[k]):
            quotas[k] += 1
            remainder -= 1

    for k in keys:
        candidates = list(buckets[k])
        rng.shuffle(candidates)
        for chosen in candidates[: quotas[k]]:
            langs[chosen] = "en"
    return langs


def generate_dataset(
    seed: int = SEED,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Generate deterministic products and reviews payload lists."""
    random.seed(seed)  # 按这个随机因子去抽选生成评论，无论多少次生成，这几次随机都是一样的评论集。换一个随机因子，进行生成的话，就是不一样的评论集了
    rng = random.Random(seed)
    deck = ShuffledDeck(rng)
    span_days = (END_DATE - START_DATE).days

    products_data: list[dict[str, Any]] = []
    reviews_data: list[dict[str, Any]] = []
    seen_contents: set[str] = set()

    for spec in PRODUCT_SPECS:
        products_data.append(
            {
                "sku": spec.sku,
                "brand": spec.brand,
                "name": spec.name,
                "category": CATEGORY,
                "price": spec.price,
                "platform": spec.platform,
            }
        )

        plan = _build_sku_plan(spec, rng)
        langs = _assign_languages(plan, spec.en_count, rng)

        sku_rows: list[dict[str, Any]] = []
        for (rating, bucket, aspect), lang in zip(plan, langs):
            for _attempt in range(20):
                if bucket == "neg":
                    title, content = _compose_negative(spec, aspect, lang, deck, rng)
                elif bucket == "mid":
                    title, content = _compose_neutral(spec, aspect, lang, deck, rng)
                else:
                    title, content = _compose_positive(spec, aspect, lang, deck, rng)
                if content not in seen_contents:
                    seen_contents.add(content)
                    break
            else:
                suffix = f"（批次参考 #{rng.randint(100, 999)}）" if lang == "zh" else f" (batch #{rng.randint(100, 999)})"
                content = f"{content}{suffix}"
                seen_contents.add(content)

            review_date = START_DATE + timedelta(days=rng.randint(0, span_days))
            helpful_votes = _sample_helpful_votes(rating, aspect, rng)
            sku_rows.append(
                {
                    "sku": spec.sku,
                    "rating": rating,
                    "title": title,
                    "content": content,
                    "aspect_hint": aspect,
                    "helpful_votes": helpful_votes,
                    "review_date": review_date,
                    "language": lang,
                    "_tie": rng.random(),
                }
            )

        # Sort chronologically so sentiments, languages, and aspects interleave naturally
        sku_rows.sort(key=lambda row: (row["review_date"], row["_tie"]))
        for seq, row in enumerate(sku_rows, start=1):
            row.pop("_tie")
            row["review_id"] = f"REV-{spec.prefix}{seq:03d}"
            reviews_data.append(row)

    return products_data, reviews_data


# ---------------------------------------------------------------------------
# Database persistence (idempotent upsert) & verification printout
# ---------------------------------------------------------------------------


async def seed_database(session: AsyncSession) -> None:
    products_data, reviews_data = generate_dataset(SEED)

    sku_to_id: dict[str, int] = {}
    for pdata in products_data:
        stmt = (
            pg_insert(Product)
            .values(**pdata)
            .on_conflict_do_update(
                index_elements=[Product.sku],
                set_={
                    "brand": pdata["brand"],
                    "name": pdata["name"],
                    "category": pdata["category"],
                    "price": pdata["price"],
                    "platform": pdata["platform"],
                },
            )
            .returning(Product.id)
        )
        product_id = await session.scalar(stmt)
        assert product_id is not None
        sku_to_id[pdata["sku"]] = product_id

    review_rows = [
        {
            "review_id": r["review_id"],
            "product_id": sku_to_id[r["sku"]],
            "rating": r["rating"],
            "title": r["title"],
            "content": r["content"],
            "aspect_hint": r["aspect_hint"],
            "helpful_votes": r["helpful_votes"],
            "review_date": r["review_date"],
            "language": r["language"],
        }
        for r in reviews_data
    ]

    expected_ids = [r["review_id"] for r in review_rows]
    # Remove any stale rows belonging to the seeded SKUs before upserting
    await session.execute(
        delete(Review).where(
            Review.product_id.in_(sku_to_id.values()),
            ~Review.review_id.in_(expected_ids),
        )
    )

    insert_stmt = pg_insert(Review).values(review_rows)
    upsert_stmt = insert_stmt.on_conflict_do_update(
        index_elements=[Review.review_id],
        set_={
            "product_id": insert_stmt.excluded.product_id,
            "rating": insert_stmt.excluded.rating,
            "title": insert_stmt.excluded.title,
            "content": insert_stmt.excluded.content,
            "aspect_hint": insert_stmt.excluded.aspect_hint,
            "helpful_votes": insert_stmt.excluded.helpful_votes,
            "review_date": insert_stmt.excluded.review_date,
            "language": insert_stmt.excluded.language,
        },
    )
    await session.execute(upsert_stmt)
    await session.commit()


async def print_verification_report(session: AsyncSession) -> None:
    products = list(
        await session.scalars(select(Product).order_by(Product.sku.asc()))
    )
    total_reviews = await session.scalar(select(func.count(Review.review_id))) or 0

    print("=" * 72)
    print(f"1. products 表总行数: {len(products)}")
    print("-" * 72)
    print(f"{'ID':<4} {'SKU':<8} {'Name':<20} {'Price':<9} {'Platform':<10} {'Category'}")
    for p in products:
        print(
            f"{p.id:<4} {p.sku:<8} {p.name:<20} ${p.price:<8.2f} {p.platform:<10} {p.category}"
        )

    print("\n" + "=" * 72)
    print(f"2. reviews 表总行数: {total_reviews}")
    print("-" * 72)

    all_reviews = list(
        await session.scalars(select(Review).order_by(Review.review_id.asc()))
    )
    by_pid: dict[int, list[Review]] = defaultdict(list)
    for rev in all_reviews:
        by_pid[rev.product_id].append(rev)

    overall_ratings = Counter(r.rating for r in all_reviews)
    overall_langs = Counter(r.language for r in all_reviews)
    unique_contents = len({r.content for r in all_reviews})
    zh_sub_lens = [
        len(r.content)
        for r in all_reviews
        if r.language == "zh" and r.aspect_hint != "general_praise"
    ]
    en_sub_words = [
        len(r.content.split())
        for r in all_reviews
        if r.language == "en" and r.aspect_hint != "general_praise"
    ]

    neg_all = overall_ratings[1] + overall_ratings[2]
    mid_all = overall_ratings[3]
    pos_all = overall_ratings[4] + overall_ratings[5]
    print(
        "总体星级分布: "
        + ", ".join(f"{s}★={overall_ratings[s]}" for s in range(1, 6))
        + f" | 差评(1-2★)={neg_all} ({neg_all / total_reviews:.1%}), "
        + f"中评(3★)={mid_all} ({mid_all / total_reviews:.1%}), "
        + f"好评(4-5★)={pos_all} ({pos_all / total_reviews:.1%})"
    )
    print(
        f"总体语言分布: zh={overall_langs['zh']} ({overall_langs['zh'] / total_reviews:.1%}), "
        f"en={overall_langs['en']} ({overall_langs['en'] / total_reviews:.1%})"
    )
    print(
        f"去重与长度检查: 唯一正文={unique_contents}/{total_reviews} | "
        f"中文非水评均值={sum(zh_sub_lens) / len(zh_sub_lens):.1f}字 | "
        f"英文非水评均值={sum(en_sub_words) / len(en_sub_words):.1f}词"
    )

    print("\n" + "=" * 72)
    print("3. 各竞品评论统计与 Top 3 aspect_hint 分布")
    print("-" * 72)
    for p in products:
        revs = by_pid[p.id]
        rc = Counter(r.rating for r in revs)
        lc = Counter(r.language for r in revs)
        n = len(revs)
        neg = rc[1] + rc[2]
        mid = rc[3]
        pos = rc[4] + rc[5]
        top3_all = Counter(r.aspect_hint for r in revs).most_common(3)
        top3_neg = Counter(
            r.aspect_hint for r in revs if r.rating <= 2
        ).most_common(3)
        top3_neg_mid = Counter(
            r.aspect_hint for r in revs if r.rating <= 3
        ).most_common(3)
        id_range = f"{revs[0].review_id}~{revs[-1].review_id}" if revs else "N/A"
        print(f"\n[{p.sku}] {p.name} ({p.platform}, ${p.price:.2f}) — {n} 条 ({id_range})")
        print(
            f"  语言: zh={lc['zh']} ({lc['zh'] / n:.1%}), en={lc['en']} ({lc['en'] / n:.1%})"
        )
        print(
            "  星级: "
            + ", ".join(f"{s}★={rc[s]}" for s in range(1, 6))
            + f" | 1-2★={neg}({neg / n:.1%}) 3★={mid}({mid / n:.1%}) 4-5★={pos}({pos / n:.1%})"
        )
        print(
            "  全部评论 Top 3 aspect_hint: "
            + ", ".join(f"{k}={v}({v / n:.1%})" for k, v in top3_all)
        )
        print(
            "  中差评(1-3★) Top 3 aspect_hint: "
            + ", ".join(f"{k}={v}" for k, v in top3_neg_mid)
        )
        print(
            "  纯差评(1-2★) Top 3 aspect_hint: "
            + ", ".join(f"{k}={v}" for k, v in top3_neg)
        )
    print("=" * 72)


async def main() -> None:
    try:
        await init_db()
        async with async_session_factory() as session:
            await seed_database(session)
            await print_verification_report(session)
    finally:
        await dispose_engine()


if __name__ == "__main__":
    asyncio.run(main())
