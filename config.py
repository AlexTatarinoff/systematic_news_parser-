#             <><><><><><><><><><><><><><><><><><><><><><><><><><>
#                    -=   К О Н Ф И Г У Р А Ц И Я  1.12   =-         
#             <><><><><><><><><><><><><><><><><><><><><><><><><><>



import os
import sys
import time
from datetime import datetime, date, timezone, timedelta
from dotenv import load_dotenv
from pathlib import Path

# %%%%%%%%%%%%%%%%%%%%%%  -1. СЕКРЕТИКИ И БД  %%%%%%%%%%%%%%%%%%%%%%

# ---------- Загрузка .env ----------

# ENV_PATH = "/kaggle/input/my-secrets/.env"   # путь к ПРИВАТНОМУ дсету на Кэгл
ENV_PATH = '/kaggle/input/datasets/alextatarinoff/parser-env/.env'

if os.path.exists(ENV_PATH):
    load_dotenv(ENV_PATH)    # для Kaggle
else:
    load_dotenv()         # ищем локально рядышком

# ---------- Параметры БД (секреты из .env) ----------

class Db:
    HOST = os.getenv("DB_HOST")
    PORT = int(os.getenv("DB_PORT", 5432))
    USER = os.getenv("DB_USER")
    PASSWORD = os.getenv("DB_PASSWORD")
    SSLMODE = "require"
    NAME = os.getenv("DB_NAME")                 # БД для популярных статей, "основная"
    NAME_ALL_ARTS = os.getenv("DB_NAME_ALL_ARTS")  # БД для всех статей
    

DB_CHOICES = {
    "all": Db.NAME_ALL_ARTS,
    "popular": Db.NAME,
}

# ВАЖНЫЙ ПАРАМЕТР: именно этот переключатель указывает, в какую БД будем парсить какие статьи
#   ...если не задано "извне"
CURRENT_DB_ALIAS = 'popular' 

def get_db_params_base(database: str) -> dict:
    '''Собираем параметры подключения для указанной БД'''
    return {
        "host": Db.HOST,
        "database": database,
        "user": Db.USER,
        "password": Db.PASSWORD,
        "port": Db.PORT,
        "sslmode": Db.SSLMODE,
    }

def get_db_params(choice: str = CURRENT_DB_ALIAS) -> dict:
    '''
    возвращаем параметры для выбранной БД
    На вход: choice
    - 'all' - бд все статьи
    - 'popular' - бд популярные статьи
    '''
    if choice not in DB_CHOICES:
        raise ValueError(f"Неизвестная БД '{choice}'. Доступны: {list(DB_CHOICES)}")
        
    return get_db_params_base(DB_CHOICES[choice])


# %%%%%%%%%%%%%%%%%%%%%%  0. СОЗДАНИЕ ТАБЛИЦ В БД  %%%%%%%%%%%%%%%%%%%%%%

# случай, когда мы запускаем парсер на пустой новёхонькой базе.
# пока влияет только на то, будут ли соответствия id - название канала НОВЫЕ, а не прописанные в моём json'e
FRESH_START = False

# tables names
TABLE_NAME_NEWS = 'news'
TABLE_NAME_ARTICLES = 'articles_briefs'
TABLE_NAME_FULL_ARTICLES = 'articles_content'
TABLE_NAME_BLOGS = 'blogs'
TABLE_NAME_AUTHORS = 'authors'
TABLE_NAME_TAGS = 'tags'
TABLE_NAME_CHANNELS = 'channels'
TABLE_NAME_FAILED_LINKS = 'failed_links'
TABLE_NAME_LAUNCHES = 'scripts_launches'

# путь к предопределённым айди каналов (если не FRESH_START,
#   будем считывать отсюда и заливать в новую БД)
START_CHANNELS_PATH = '/content/drive/MyDrive/channels.json'
# аналогично, путь к инфе по тэгам
START_TAGS_PATH = '/content/drive/MyDrive/tags.json'


# %%%%%%%%%%%%%%%%%%%%%%  1. ДЛЯ ПАРСЕРА БРИФОВ  %%%%%%%%%%%%%%%%%%%%%%

# путь для записи json'ов для случая, если не удалось сохранить в БД
#    в случае Кэгл тут имя_юзера/датасет, который будем исп. как "папку" для сохранения
SAVING_RESULTS_PATH = 'alextatarinoff/parser-saved'

# ---------- ПАРАМЕТРЫ ПАРСЕРА ----------

MSK = timezone(timedelta(hours=3))

class BriefsParser:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
        "Accept": "application/json"
    }
    # урл, в который стучимся с аргументами
    QUERY_BASE_URL = 'https://www.sports.ru/core/post/list/?args='   
    # смещение начала сбора статей для режима "все статьи". по дефолту - собираем статьи старше 1 дня (пока такой план)
    TIMESHIFT = 24
    # параметры для football / best
    ARGS_FOOTBALL_ARTICLES = {
        "filter": {
            "type": "section-name",
            "name": "football",
            "sub-name": "",
            "article_type": "best"
        },
        "feeding": {
            "type": "time",
            # Для самого первого запроса можно поставить текущее время (в секундах)
            "last_published":int(time.time())
        }
    }
        # ---------- РЕЖИМ ПАРСИНГА ПО УМОЛЧАНИЮ ----------

    # 3 варианта: 'till_last_saved', 'n_last_articles', 'till_certain_date'
    PARSE_MODE = 'till_last_saved'
    # для режима "парсить до определённой даты" мы юзаем ту же переменную last_saved_ts, в которую кладём таймстемп даты из PARSE_UNTIL
    PARSE_UNTIL = '2026-10-15 00:00'   
    # для режима "скачать последние N статей" ('N_last_articles') нужно вручную задать след. константу
    # не забываем, что реальное кол-во забранных статей будет кратно десяти: задали 3 - получили 10, задали 11 - держите 20

    #для поп. статей было дост. 20-30 в день, для всех - надо уже под 200...
    # ...так, нашёл ещё причину, почему статьи могли не захватываться... здесь надо брать С ЗАПАСОМ!
    #    просто потому, что если мы не захватили статьи на краешке батча, самые старые, черездень они ПОЧТИ ГАРАНТИРОВАННО не попадут в батч... ведь нижняя граница уедет на +статей за день, и норма должна быть х2 от обычной, а у нас она константа, если всё ок со связью было...
    ARTICLES_TO_FETCH = 220 # по данным за 1 мес., больше 194 не было. пусть пока 220 постоит

def get_parser_args(db_alias=CURRENT_DB_ALIAS, timeshift=BriefsParser.TIMESHIFT):

    if db_alias == 'popular':
        atype = 'best'
        timeshift = 0
    elif db_alias == 'all':
        atype = 'all'
        timeshift = timeshift
    else:
        raise ValueError(f"Неизвестный тип статей для парсинга' {db_alias}'. Возможны варианты: {list(DB_CHOICES)}")
    # стартовые параметры GET-запроса для получения статей по всем блогам / best
    # у спортса тут УТЦ+0, костылим УТЦ+3
    last_published = int((datetime.now(MSK) - timedelta(hours=timeshift)).timestamp())
    # ARGS_ALL_ARTICLES
    args = {
    "filter": {
        "type":"homepage",
        "article_type":atype  # best - популярные статьи, all - все статьи
      },
     "feeding": {
         "type":"time",
         "last_published":last_published
       }
    }
    
    return args

# простой фильтр для секции "все статьи" ("новые" для спортса). там много мусора, поэтому он имеет смысл
class ALL_ARTICLES_FILTER:
    #весь октябрь собрали с likes=1, c 3.12 поднял до Likes=2
    likes = 2  # кол-во лайков должно быть больше этого числа, предельно мягко пока 
    total = 0  # НЕ ЮЗАЕТСЯ. чтобы не путать, на спортсе тотал = likes-dislikes
    dislikes = 0 # НЕ ЮЗАЕТСЯ


# %%%%%%%%%%%%%%%%%%%%%%  2. ДЛЯ ПАРСЕРА ПОЛНОЙ ИНФЫ ПО СТАТЬЯМ  %%%%%%%%%%%%%%%%%%%%%%

# ---------- ПАРАМЕТРЫ ПАРСЕРА ----------

class FullArtParser:
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8',
        'Accept-Language': 'ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7',
        'Accept-Encoding': 'gzip, deflate, br',
        'Connection': 'keep-alive',
        'Referer': 'https://www.sports.ru/'
    }  
    ARTICLES_TO_FETCH = 160  # для всех статей надо не 40, а все 160 (можно устанавливать меньше, чем для брифов, не будут успевать накапливаться)
    # сколько раз проверяем недоступные ссылки, прежде чем их вычеркнуть, т.е. задать поле inaccessible=TRUE в таблице брифов)
    #  ВАЖНО: проверки не в рамках одной сессии ПАРСЕРА (НЕ кол-во retry), а в каждом запуске СКРИПТА (раз в день)
    FAILED_LINKS_TRIES = 3

# %%%%%%%%%%%%%%%%%%%%%%  3. ДЛЯ АНАЛИЗАТОРА  %%%%%%%%%%%%%%%%%%%%%%


# задаём папку, в которой будут сохраняться графики и таблички
#    (подпапки вида 2026-11-13 будут создаваться автоматом)
ANALYSIS_REPORTS_DIR = Path('reports')

# берём довольно произвольный порог минимума голосов, по
#   нему фильтруем (>=) статьи для некот. метрик
MIN_VOTES_THRESHOLD = 20        # было 40, поставил на 20 - для топ-тэгов 11 статей вылетает, а авторов для них и так немного :)

# мин. кол-во статей (>=) в объекте, чтобы их начать учитывать
# пока применяю только в полярности по каналам
MIN_ART_THRESHOLD = 3

# фильтр удаляет из анализа авторов, которые преуспели в спаме иишными и околоподобными статьями
NEIROSPAM_FILTER = True


# %%%%%%%%%%%%%%%%%%%%%%  4. ДЛЯ ПУБЛИКАТОРА  %%%%%%%%%%%%%%%%%%%%%%

# коннект к Гитхабу, чтобы заливать туда Отчоты Анализатора
GITHUB_USER = os.getenv('GITHUB_USER')
REPO_NAME = "snp_analyzer"
TOKEN = os.getenv('TOKEN')