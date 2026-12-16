# %% [code] {"id":"FkvTMyxO8L5b","execution":{"iopub.status.busy":"2026-12-13T23:29:19.642709Z","iopub.execute_input":"2026-12-13T23:29:19.643008Z","iopub.status.idle":"2026-12-13T23:29:21.349376Z","shell.execute_reply.started":"2026-12-13T23:29:19.642983Z","shell.execute_reply":"2026-12-13T23:29:21.348515Z"},"jupyter":{"outputs_hidden":false}}
# ==========================================================
# ------------===  СТАТ. ФУНКЦИИ, АГРЕГАЦИИ  ===------------
# ==========================================================


import time
import math
import random
import requests
import sys
import json
import pandas as pd
import numpy as np
import logging
import re
import regex
import ast
import psycopg2
import matplotlib.pyplot as plt
import matplotlib.font_manager as fm
import matplotlib.ticker as ticker

import matplotlib.patheffects as path_effects
import seaborn as sns
import traceback

from matplotlib.ticker import FuncFormatter
from datetime import datetime, date, timezone, timedelta
from pathlib import Path
from itertools import cycle
from psycopg2.extras import execute_values

# наши работы дальше )
from config_graphics import COLOR_THEMES, TB_COLORS
import config

import analyzer_data_utils as adu
from analyzer_data_utils import saving_results, save_table_with_bars

DB_CHOICE = config.CURRENT_DB_ALIAS  # 'popular' или "all"
# DB_CHOICE = 'all'
DB_PARAMS = config.get_db_params(DB_CHOICE)

UTC_ZONE = config.MSK

ANALYSIS_REPORTS_DIR = config.ANALYSIS_REPORTS_DIR

MIN_VOTES_THRESHOLD = config.MIN_VOTES_THRESHOLD   # было 40, поставил на 20 - для топ-тэгов 11 статей вылетает, а авторов для них и так немного :)

# мин. кол-во статей (>=) в объекте, чтобы их начать учитывать
# пока применяю только в полярности по каналам
MIN_ART_THRESHOLD = config.MIN_ART_THRESHOLD

# фильтр удаляет из анализа авторов, которые преуспели в спаме иишными и околоподобными статьями
NEIROSPAM_FILTER = config.NEIROSPAM_FILTER 

# эта штука нам поможет "прокидывать" дикт с id->имя_автора в видимости всего скрипта!
_AUTHORS_CACHE = None


# по подсказке ИИ заменил костыльную добавку дикта с авторами в аргумент функций на инит в глобальную переменную
def init_authors(authors_names: dict):
    """Явная инициализация словаря на старте основного скрипта."""
    global _AUTHORS_CACHE
    _AUTHORS_CACHE = authors_names

def get_author_name(author_id) -> str:
    if _AUTHORS_CACHE is None:
        raise RuntimeError("Словарь авторов не инициализирован! Вызови init_authors()")
    return _AUTHORS_CACHE.get(author_id, str(author_id))


# :::::::::  базовая инфа по статьям в разрезе каналов  :::::::::

def stat_basic(df, date_from=None, date_to=None, 
               saving=False, output_folder=None, db_params=DB_PARAMS):
    '''
    выдаём самую базовую стату: кол-во статей по каналам, кол-во авторов,
    самый многопишущий автор (не по статьям, а по средн. кол-ву слов в его статьях) и т.д.

    Агрегацию всю заказал ИИшке, прост лень, код простой :)
    '''
    

    # Шаг 1: Разворачиваем списки авторов (как в прошлом шаге)
    df_exploded = df.explode('authors_id').dropna(subset=['authors_id'])

        # Шаг 2: Группируем по каналам
    df_analytics = df_exploded.groupby('channel_name').agg(
        total_authors=('authors_id', 'nunique'),     # Уникальные авторы посчитаются корректно!
        total_articles=('article_id', 'nunique'),    # ВАЖНО: используем 'nunique' вместо 'count'
        avg_words_count=('words_count', 'mean'),     # Среднее количество слов
        avg_images_count=('images_count', 'mean')    # Среднее количество картинок
    ).reset_index()

    # Шаг 3: Считаем среднее количество статей на одного автора
    df_analytics['avg_articles_per_author'] = (
        df_analytics['total_articles'] / df_analytics['total_authors']
    )

    # Округляем для красоты
    df_analytics = df_analytics.round({
        'avg_words_count': 1,
        'avg_images_count': 1,
        'avg_articles_per_author': 2
    }).sort_values(by='total_articles', ascending=False)

    # Шаг 2: Считаем среднее количество слов на одну статью для каждого АВТОРА в каждом КАНАЛЕ
    # (Выражение "сумма слов / кол-во статей" — это и есть среднее арифметическое 'mean')
    df_authors_by_channel = df_exploded.groupby(['channel_name', 'authors_id']).agg(
        words_per_article=('words_count', 'mean')
    ).reset_index()

    # Шаг 3: Находим для каждого канала строку с максимальным значением words_per_article
    # Метод idxmax() вернет индексы строк с максимальными значениями для каждого канала
    max_indices = df_authors_by_channel.groupby('channel_name')['words_per_article'].idxmax()

    # Фильтруем промежуточный датафрейм по этим индексам
    df_max_authors = df_authors_by_channel.loc[max_indices].rename(columns={
        'words_per_article': 'max_avg_words_per_article',
        'authors_id': 'most_talkative_author_url'
    })

    # Шаг 4: Мержим полученные данные с нашей основной таблицей базовой аналитики
    df_final = pd.merge(
        df_analytics,
        df_max_authors[['channel_name', 'max_avg_words_per_article', 'most_talkative_author_url']],
        on='channel_name',
        how='left'
    )

    #upd 12.12 добавим имена. дублирование того, что ниже по Анализатору, ну да ладно
    # authors_names = dict(adu.GetAuthorsNames(df_final['most_talkative_author_url'].to_list(), db_params))
    df_final['most_talkative_author'] = df_final['most_talkative_author_url'].map(get_author_name)

    # для удобства сгенерим урлы вместо айдишников (надо ещё подковырять сохранятор дфреймов, чтобы урлы прописывал в хтмл как ссылки...)
    df_final['most_talkative_author_url'] = df_final['most_talkative_author_url'].apply(lambda x: 'https://www.sports.ru/profile/'+str(x))

    # и переставляем 2 предп. колонки местами. корявенько, но пусть :)
    df_final = pd.concat([df_final.iloc[:, :-2], df_final.iloc[:, -1:], df_final.iloc[:, -2:-1]], axis=1)

    saved_path = None
    # сохраняем в симпатишную хтмл-таблицу, если просят
    if saving == True:
        # if not output_folder or not Path(output_folder).exists():
        #     print(f'БЫВАЕТ: Папка для сохранения графика (путь: {output_folder}) не задана или не существует, сохраняем в текущую')
        #     output_folder = ''

        if date_from is None or date_to is None:
            caption_tb = f'Базовая статистика за последние N статей (N={len(df)})'
        else:
            caption_tb = f'Базовая статистика за период {date_from} — {date_to}'

        try:
            # а в имени файла оставим None, если не задан период - чтобы было понятно, что он не задан :)
            filename_table = f'basic_stats({date_from}-{date_to})_{datetime.now().strftime("%d_%m-%H_%M")}.html'
            fpath_tb = Path(output_folder) / filename_table

            saved_path = saving_results(
                table=df_final, date_from=date_from, date_to=date_to,
                output_folder=output_folder,
                table_fname_prefix='basic_stats',
                caption_table = caption_tb,
                exclude_cols=[], url_cols=['most_talkative_author_url'],
                bar_width=120, tb_colors=TB_COLORS['bluey']
                )

            # df_to_html_v3(df_final, path=fpath_tb,
            #   sticky_header=True, col_urls=['most_talkative_author'],
            #   undertext="что тут проихсодит?", col_min_width=140,
            #   styles=greeny)


        except Exception as e:
            print(f'Не получилось сохранить таблицу {filename_table}, \nошибка: {e}')
            print(traceback.format_exc())

    # иначе просто выводим на экран (убрать на скрипте!)
    else:
        display(df_final)

    return saved_path, df_final


# :::::::::::::  фишка номер раз: Полярность!  :::::::::::::

def PolarityCalc(votes_data):
    '''
    Вычисляем Polarity ratio для каждой статьи с указанной инфой по лайкам\дизам

    На вход: словарь с подобными айтемами - '3562906': {'rate_total': 229, 'rate_fu': 23},
    '''

    # проходимся в цикле по всему словарю, да калькулируем нашу полярность
    # тоже довольно просто, но я сперва через датафрем сделал, им привычнее ))
    votes_data_all = []

    if not votes_data:
        print('В данных пусто, выходим...')
        return

    for i, likes in votes_data.items():
        # важно помнить, что на спортсе total - это лайки МИНУС дизлайки
        rate_total = likes.get('rate_total')
        rate_dislikes = likes.get('rate_fu')
        rate_likes = rate_dislikes + rate_total

        if rate_total is None or rate_dislikes is None:
            print('КРИТИЧНО: не найдены данные по голосам, м.б. оригинальные названия ключей изменились. Передано:', likes)
            continue

        # max возможная Полярность - когда лайки==дизам, но тогда тотал==0... поэтому делаем небольшую прибавку, чтобы можно быть посчитать формулу
        # выбрано так, чтобы была интерпретация: макс полярность при 100 голосах == 10 (10.000000157100214 если точно :)
        if rate_total == 0:
            rate_total = 0.0977517
        if rate_dislikes == 0:
            rate_dislikes = 0.000000000001

    # ------ ФОРМУЛА! САМОПРИДУМАННАЯ :) --------
        # тотал может быть < 0, посему abs. апд. вообще не так в случае спортса, они отдают всегда + там ))
        # апд.21.10.26 изменил лог10 на лог2 для поправки на нулевой тотал и новую интерпретацию
        # 22.10 попрб. домножение числителя на (like*diz) - апд. попробовал - не, ХРЕНЬ выходит !!
        # 23.10 понял, что непр. считал - rate_total + rate_dislikes - это не общ. колво голосов, это же колво лайков у спортса, а общее будет rate_total + rate_dislikes + rate_dislikes
        polarity_ratio = -math.log2(abs(rate_total / (rate_total + 2*rate_dislikes + 0.000000000001)))

        # моя формула с увеличением скора при большем колве голосов

        # harmonic mean
        # polarity_ratio = 2*rate_likes*rate_dislikes/(rate_likes + rate_dislikes)

        # отдаём НОРМАЛЬНОЕ НАЗВАНИЕ ТОТАЛ - СУММУ ЛАЙКОВ И ДИЗОВ, хорош запутывать уже ))
        votes_data_all.append({
            'article_id': i,
            'votes_dislikes': rate_dislikes,
            'votes_total': rate_dislikes + rate_likes,
            'polarity_ratio': round(polarity_ratio, 6)
        })

    # вернём сразу отсортированное, нам не жалко!
    return votes_data_all

# %% [markdown] {"id":"K7BRpErcJ1zw","jupyter":{"outputs_hidden":false}}
# #### Дизы средние по авторам

# %% [code] {"id":"_oY2HHR1fJG4","execution":{"iopub.status.busy":"2026-12-13T08:16:09.120984Z","iopub.execute_input":"2026-12-13T08:16:09.122613Z","iopub.status.idle":"2026-12-13T08:16:09.139477Z","shell.execute_reply.started":"2026-12-13T08:16:09.122571Z","shell.execute_reply":"2026-12-13T08:16:09.138176Z"},"jupyter":{"outputs_hidden":false}}
# ----- стата: авторы с наибольшим процентом средн. дизлайков в статьях -----

def stat_authors_dis_ratio(df, topN=7, date_from=None, date_to=None,
        saving=False, output_folder=None, chart_fname_prefix='chart_aut_dis_ratio', table_fname_prefix='table_aut_dis_ratio'):
    '''
    Рассчитываем (и сохраняем, если надо) авторов с наибольшим процентом
    дизлайков в статьях

    topN - сколько авторов брать в топ по метрике, 7 по дефолту
    '''

    # внезапно вот захотелось такую "защиту" поставить :)
    # дфрейм нормально отобразит минус, но нам много авторов не надо, и в обратную сторону отображение тоже...
    topN = 20 if abs(int(topN)) > 20 else abs(int(topN))
    # ТОП-7 авторов по проценту дизлайков в их статьях
    # агрегация
    agg_dis_ratio = (
        df.groupby(['authors_id', 'author_name'], as_index=False)['dislikes_ratio']
        .mean().sort_values(by='dislikes_ratio', ascending=False)
        .head(topN)
    )

    # 13.12 лол, да, вот такое бывает, когда втискиваешь скрипт на кэггл с минимумом данных ))
    if len(agg_dis_ratio) == 0:
        print('БЫВАЕТ: слишком мало данных, чтобы составить сводку по дизлайкам у авторов')
        return None
    # отрисовка
    # ДА, получается у нас процессинг данных и отрисовка в одной функции, что не очень гут
    # но тут агрегация простенькая, не хочется выносить отдельно...

# Средний процент дизлайков среди *авторов*. Сначала находим средний диз для каждого автора, а потом
# усредняем и его
    mean_dis_ratio = (
        df.groupby(['authors_id', 'author_name'], as_index=False)['dislikes_ratio']
        .mean()
        ['dislikes_ratio'].mean()
    )

    # высчитываем отклонение от среднего по всем авторам в %
    agg_dis_ratio['percent_above_average'] = round(100*(agg_dis_ratio['dislikes_ratio'] - mean_dis_ratio)/mean_dis_ratio, 0).astype(int)

    plt.style.use('default')

    ax = agg_dis_ratio.sort_values(by='dislikes_ratio').plot(
        x='author_name',
        y='dislikes_ratio',
        kind='barh',
        legend=False,
        figsize=(8, 6),
        xlabel='Средняя доля дизлайков',
        ylabel='',
        label='',
        colormap='RdYlBu'
    )

    # поставлю "ручную" подпись вместо легенды (показать среднее)
    y_text_pos = len(agg_dis_ratio) - 0.6
    x_offset = 0.02
    # определяем, с какой стороны от линии среднего будет подпись (чтобы не вылезала за границы чарта)
    if mean_dis_ratio < agg_dis_ratio['dislikes_ratio'].max()/2:
        align = 'left'
    else:
        align = 'right'
        x_offset *= -1

    ax.text(
        mean_dis_ratio+x_offset, y_text_pos,
        f'Среднее по всем авторам: {mean_dis_ratio:.2f}',
        color='gray',
        fontsize=9,
        fontweight='bold',
        ha=align,
    )
    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)

    # задаём отдельно, чтобы влиять на паддинг
    ax.set_title(f'Топ-{topN} авторов по доле дизлайков (за {date_from} - {date_to})', pad=27)

    # средняя доля дизлайков у всех авторов
    plt.axvline(x=mean_dis_ratio, color='#d0d0d0', linestyle=':', label=f'Среднее по всем авторам ({mean_dis_ratio:.2f})', linewidth=2)

    # несмотря на названия, это длины баров
    widths = [f.get_width() for f in ax.containers[0]]
    # закостылил, чтобы число не улетало за ось Y, по=хорошему надо авторов с нулём ratio фильтровать
    labels_in = [f'{w*100:.1f}%' if w > 0.005 else '' for w in widths]
    ax.bar_label(ax.containers[0], labels=labels_in,
                padding=-33,
                # label_type='center',
                fontsize=9, fontweight='bold', color='white')

    # убрал легенду, некрасиво закрывает бары
    # plt.legend(loc='best')
    plt.tight_layout()
    paths = None

        # текст-расшифровка показателей под таблицей
    undertext='''Показатели:<br>
<b>dislikes_ratio</b> - доля дизлайков; например, 0.7 - 7 из 10 голосов в текстах автора - дизлайки<br>
<b>percent_above_average</b> - на сколько % показатель превышает сред. долю дизлайков; например, на 200% - это больше в 3 раза<br>
<br>Выборка:<br>люди, написавшие за указанный период столько же (или больше) статей, сколько 95% авторов, но не меньше одной. Учитываются статьи, получившие больше медианного значения голосов.
    '''

    if saving == True:
        paths = saving_results(chart=plt, table=agg_dis_ratio,
                       date_from=date_from,
                       date_to=date_to,
                       chart_fname_prefix=chart_fname_prefix,
                       table_fname_prefix=table_fname_prefix,
                       caption_table=f'ТОП-{topN} авторов по доле дизлайков за {date_from}-{date_to}',
                       undertext=undertext,
                       output_folder=output_folder)
        plt.close('all')
    else:
        plt.show();
        display(agg_dis_ratio)

    return paths

# %% [markdown] {"id":"7vGRjCF3KIUU","jupyter":{"outputs_hidden":false}}
# #### Топ статей по голосам

# %% [code] {"id":"y5JRGMa7iZeQ","execution":{"iopub.status.busy":"2026-12-13T08:16:09.141430Z","iopub.execute_input":"2026-12-13T08:16:09.142836Z","iopub.status.idle":"2026-12-13T08:16:09.187866Z","shell.execute_reply.started":"2026-12-13T08:16:09.142799Z","shell.execute_reply":"2026-12-13T08:16:09.186671Z"},"jupyter":{"outputs_hidden":false}}
# ----- СТАТА: статьи с наибольшим количеством проголосовавших -----

def stat_arts_most_voted(df, init_authors, topN=10, date_from=None, date_to=None,
                         saving=False, stat_by_channels=False, output_folder=Path('')):
    '''
    Считаем и тут же показываем\сохраняем в табличке статьи с наибольшим
    количеством проголосовавших.

    НА ВХОД:
    topN - сколько топ-статей показывать в ОБЩЕй таблице (без деления на виды спорта)
    stat_by_channels - надо ли отдельно сохранить данные в разбивке по видам спорта
        (там всегда по топ-5 статей показываем)

    НА ВЫХОД: пути с сохранёнными хтмльками или None's в кортеже:
        первый путь - общий топ, второй путь - разбивка по каналам
    '''

    print('Считаем и показываем\сохраняем статистику по статьям с максимумом голосов за рассматриваемый период')

    # группируем так, что не будут задваиваться статьи с неск. авторами
    art_most_voted = df.groupby(['article_id', 'title', 'votes_total', 'channel_name'], as_index=False).agg(
        votes_total = ('votes_total', 'max')
    ).sort_values(by=['votes_total','channel_name'], ascending=False).reset_index(drop=True)

    # добавляем колонку с урлом
    art_most_voted['article_url'] = (
    'https://www.sports.ru/'
    + art_most_voted['channel_name'].astype(str) + '/blogs/'
    + art_most_voted['article_id'].astype(str) + '.html'
    )

    # если хочется (апд. нужно, ну:) добавить авторов - делаем "обратное" присоединение
    art_most_voted['authors_id'] = (
        art_most_voted['article_id']
        .map(init_authors)
    )

    # а теперь айдишники превращаем в имена авторов (предусмотрели NaN, из-за которых выражение падает )
    art_most_voted['authors_name'] = art_most_voted['authors_id'].apply(
        lambda x: ', '.join([get_author_name(id) for id in x])
        if isinstance(x, list) else '{неизвестен}'
        )
    art_most_voted = art_most_voted.drop('authors_id', axis=1)    # айди нам больше не нужен...

    saved_path = None
    merged_path = None

    if saving:
        # сохраним в файл
        saved_path = saving_results(
                chart=None, table=art_most_voted.drop(['article_id'], axis=1)[:topN],
                date_from=date_from,
                date_to=date_to, output_folder=output_folder,
                table_fname_prefix=f'top{topN}_voted_arts',
                caption_table = f'ТОП-{topN} статей с наибольшим количеством голосов за период {date_from}-{date_to}',
                exclude_cols=[],
                url_cols=['article_url']
                )
    else:
        print(f'ТОП-{topN} статей с наибольшим количеством голосов')
        display(art_most_voted.drop(['article_id'], axis=1)[:topN])

    # если нужны данные в разрезе по каналам...
    # ...мы только сохраняем, не показываем
    channels_by_art_num = df['channel_name'].value_counts().index

    # если нужна стата по всем каналам отдельно и в общем файле
    if stat_by_channels and saving:
        paths = []
        # бесконечный итератор по ключам
        colors_cycle = cycle(TB_COLORS)
        by_channels_path = Path(output_folder) / 'by_channels'
        # та же метрика в разрезе ВСЕХ каналов, по топ-5 статьям
        print(f'Готовим отдельные файлы с топ-статьями по {len(channels_by_art_num)} каналам...')
        for i in channels_by_art_num:

            df_to_save = (art_most_voted
                .query('channel_name == @i')[:5]
                .drop(['article_id', 'channel_name'], axis=1) # у нас есть урл, а канал прописан в заголовке
            )
            tb_path = saving_results(
                table=df_to_save, date_from=date_from, date_to=date_to,
                output_folder=by_channels_path,
                table_fname_prefix = f'{i}_top_voted',
                caption_table=f'Топ-5 статей на канале {i}',
                url_cols=['article_url'],
                tb_colors=TB_COLORS[next(colors_cycle)]  #каждый канал - в своём цвете (пока не начнут повторяться:), удобно ориентироваться

            )
            paths.append(by_channels_path / tb_path[1])

        # а теперь собираем все эти отд. файлы в один и сохраняем...
        merged_path = adu.merge_html_files(paths,
                        output_path=by_channels_path / 'top_voted_by_channels.html',
                        main_caption=f'Статьи-лидеры по количеству голосов в разрезе каналов за период {date_from}-{date_to}'
                        )
        # костыль, чтобы в merged_path сразу возвращать путь, годный для вставки в html без доп. танцев
        if merged_path:
            merged_path = 'by_channels/' + 'top_voted_by_channels.html'
        print('Общий файл с топ-статьями по каналам сохранён здесь:', merged_path)

    return (saved_path[1] if saved_path else None, merged_path)


# #### Max дизы и лайки

# %% [code] {"id":"YZLkpETf25K2","execution":{"iopub.status.busy":"2026-12-13T08:16:09.189343Z","iopub.execute_input":"2026-12-13T08:16:09.189836Z","iopub.status.idle":"2026-12-13T08:16:09.228043Z","shell.execute_reply.started":"2026-12-13T08:16:09.189794Z","shell.execute_reply":"2026-12-13T08:16:09.226853Z"},"jupyter":{"outputs_hidden":false}}
# ````` максимальные дизы и лайки по авторам (статьям) `````

def stat_authors_dis_like_max(df, topN=5, date_from=None, date_to=None, saving=False,
                          output_dir=Path(''), tb_colors_dslk=TB_COLORS['bricks'],
                          tb_colors_lk=TB_COLORS['greeny']):

# 1. -- агрегируем данные для задизлайканных авторов (статей) --
    agg_topdislikes = (
        df.groupby(['article_id', 'channel_name'], as_index=False)
        .agg(
            dislikes=('votes_dislikes', 'max'),
            total_votes=('votes_total', 'max')  # см. примечание выше, зачем это тут
        )
        .sort_values(by=['dislikes', 'total_votes'], ascending=[False, False])
        .reset_index(drop=True)
        .head(topN)
    )

    agg_topdislikes['authors_id'] = (
        agg_topdislikes['article_id']
        .map(dict(zip(df['article_id'], df['authors_id'])))
    )

    #15.12 такое получение не работает в новой архитектуре... закостылил пробросом словаря из основного скрипта Анализатора
    # разворачиваем айдишки в одномерный список, чтобы получить из БД имена
    # flattened_aut_ids = [aid for aidrow in agg_topdislikes['authors_id'].values for aid in aidrow]
    # получаем имена
    # id_to_map = adu.GetAuthorsNames(flattened_aut_ids, DB_PARAMS)
    # "диктуем" имена :)
    # dict_id_to_map = dict(id_to_map)
    agg_topdislikes['authors_name'] = (
        agg_topdislikes['authors_id']
        .apply(lambda x: ', '.join(get_author_name(item) for item in x)) # для красоты записали как строки, через запятую
    )

    # не нужно для вывода
    agg_topdislikes.drop('authors_id', axis=1, inplace=True)
    # заменяем айдишники статей на урлы
    agg_topdislikes['article_url'] = (
        'https://www.sports.ru/'
        + agg_topdislikes['channel_name'].astype(str) + '/blogs/'
        + agg_topdislikes['article_id'].astype(str) + '.html'
        )
    # переставили для красоты
    agg_topdislikes = agg_topdislikes[['dislikes','authors_name','total_votes','article_url','channel_name']]

# 2. -- агрегируем данные для облайканных авторов (статей) --
    agg_toplikes = (
        df.groupby(['article_id', 'channel_name'], as_index=False)
        .agg(
            likes=('votes_likes', 'max'),
            total_votes=('votes_total', 'max')  # см. примечание выше, зачем это тут
        )
        .sort_values(by=['likes', 'total_votes'], ascending=[False, False])
        .reset_index(drop=True)
        .head(topN)
    )

    agg_toplikes['authors_id'] = agg_toplikes['article_id'].map(dict(zip(df['article_id'], df['authors_id'])))

    
    # 16.12 переделал всё изящнее, с сохр. дикта с авторами в одном месте - get_author_name, чтобы не лезть в БД и не прокидывать в функции как аргумент
    # разворачиваем айдишки в одномерный список, чтобы получить из БД имена
    # flattened_aut_ids = [aid for aidrow in agg_toplikes['authors_id'].values for aid in aidrow]
    # получаем имена
    # id_to_map = adu.GetAuthorsNames(flattened_aut_ids, DB_PARAMS)
    # "диктуем" имена :)
    # dict_id_to_map = dict(id_to_map)
    # в цикле пересобираем колонку с именами по строкам
    # names_column = []
    # for row in agg_toplikes['authors_id']:
    #     nms_row = []
    #     for item in row:
    #         nms_row.append(dict_id_to_map.get(item))
    #     names_column.append(nms_row)
    # agg_toplikes['authors_names'] = names_column

    # решил в лоб, но всё можно сделать изящнее через лямбду :)
    agg_toplikes['authors_name'] = (
        agg_toplikes['authors_id']
        .apply(lambda x: ', '.join(get_author_name(item) for item in x)) # для красоты записали как строки, через запятую
    )

    # этот ид не нужн для вывода
    agg_toplikes.drop('authors_id', axis=1, inplace=True)
    # заменяем айдишники статей на урлы
    agg_toplikes['article_url'] = (
        'https://www.sports.ru/'
        + agg_toplikes['channel_name'].astype(str) + '/blogs/'
        + agg_toplikes['article_id'].astype(str) + '.html'
        )

    # переставили для красоты
    agg_toplikes = agg_toplikes[['likes', 'authors_name', 'total_votes', 'article_url', 'channel_name']]

# 3. -- всё сохраняем или показываем --
    if saving:
        try:
            # и теперь сохраним как табличку
            tb_path_ds = save_table_with_bars(
                agg_topdislikes,
                path=output_dir / f'topdislikes_table_{date_from}-{date_to}.html',
                caption=f'Топ авторов по макс. дизлайку за период {date_from}-{date_to}',
                url_cols=['article_url'],
                tb_colors=tb_colors_dslk
                )
            tb_path_lk = save_table_with_bars(
                agg_toplikes,
                path=output_dir / f'toplikes_table_{date_from}-{date_to}.html',
                caption=f'Топ авторов по макс. лайку за период {date_from}-{date_to}',
                url_cols=['article_url'],
                tb_colors=tb_colors_lk
                )

            return (tb_path_ds, tb_path_lk)
        except Exception as e:
            print('ВАЖНО: не удалось записать табличку с максимальными дизами', path)
    else:
        print('Топ авторов по дизлайкам')
        display(agg_topdislikes)
        print('\nТоп авторов по лайкам')
        display(agg_toplikes)

# %% [markdown] {"id":"knXhwFPvJnpQ","jupyter":{"outputs_hidden":false}}
# #### Полярности

# %% [code] {"id":"2dcj3VNTm1le","execution":{"iopub.status.busy":"2026-12-13T08:16:09.294658Z","iopub.execute_input":"2026-12-13T08:16:09.295161Z","iopub.status.idle":"2026-12-13T08:16:09.307212Z","shell.execute_reply.started":"2026-12-13T08:16:09.295131Z","shell.execute_reply":"2026-12-13T08:16:09.306216Z"},"jupyter":{"outputs_hidden":false}}
# --- средняя полярность авторов, агрегируем и рисуем ---

def stat_authors_polarity(df, topN=7, date_from=None, date_to=None,
                          min_votes_threshold=MIN_VOTES_THRESHOLD,
                          saving=True, output_folder=None,
                          fname_prefix='aut_polarity_chart'):
    '''
    считаем и рисуем полярность авторов, топ-N
    '''

    # обязательно забираем только статьи с достаточным числом голосов, иначе автор с двумя +-голосами сломает реальную картину
    agg_polarity = (df.query('votes_total >= @min_votes_threshold')
        .groupby(['authors_id', 'author_name'], as_index=False)
        .agg(
            polarity=('polarity_ratio', 'mean'),
            votes=('votes_total', 'mean')
        )
        .sort_values(by=['polarity', 'votes'], ascending=[False, False])
        .reset_index(drop=True)
        .head(topN)
    )

    # а тут среднее именно по АВТОРАМ, а не статьям...
    mean_author_polarity = (df.query('votes_total >= @min_votes_threshold')
        .groupby('authors_id', as_index=False)
        ['polarity_ratio'].mean()       # берём среднее для каждого автора (на выходе - куча авторов с личной статой)
        ['polarity_ratio'].mean()       # и считаем среднее по всем авторам (на выходе - 1 значение статы)
        )

    plt.style.use('dark_background')

    ax = agg_polarity.plot(
        x='author_name',
        y='polarity',
        kind='barh',
        figsize=(9, 6),
        color='#4ade80',  # приятный «свежий» зелёный (по мнению иишки)
        ylabel='',
        label='_nolegend_',
    )

    ax.set_title(f'Средняя полярность статей авторов (топ-{topN}) за {date_from} - {date_to}', pad=30)
    ax.grid(axis='y', linestyle='--', alpha=0.4, color='#cccccc')
    # добавим линию среднего
    ax.axvline(x=mean_author_polarity, color='white', linewidth=2.5, linestyle=':', label=f'среднее по авторам: {mean_author_polarity:.2f}')

    ax.legend(loc='upper right', frameon=True, facecolor='#504D35', fontsize=10)
    ax.set_xlabel(xlabel=f'Коэффициент полярности', labelpad=15)

    ax.spines['top'].set_visible(False)
    ax.spines['right'].set_visible(False)
    ax.spines['left'].set_visible(False)

    plt.tight_layout()
    chart_path = None
    if saving:
        chart_path = saving_results(
            chart=plt, date_from=date_from, date_to=date_to, output_folder=output_folder,
            chart_fname_prefix=fname_prefix
        )
        plt.close('all')
    else:
        plt.show()

    return chart_path

# %% [code] {"id":"ifM0B6JWJXjD","execution":{"iopub.status.busy":"2026-12-13T23:34:28.489623Z","iopub.execute_input":"2026-12-13T23:34:28.490447Z","iopub.status.idle":"2026-12-13T23:34:28.499156Z","shell.execute_reply.started":"2026-12-13T23:34:28.490415Z","shell.execute_reply":"2026-12-13T23:34:28.498149Z"},"jupyter":{"outputs_hidden":false}}
# ----- топ-N статей с самой высокой полярностью -----

def stat_art_polarity_top(df, topN=7, date_from=None, date_to=None,
                          min_votes_threshold=MIN_VOTES_THRESHOLD,
                          saving=False, output_folder=None,
                          fname_prefix='art_polarity_top'):

    '''
    Выдаём или сохраняем топ-N статей по максимуму полярности
    '''

    pr_by_articles = (
    df.query('votes_total >= @min_votes_threshold')
        .sort_values(by=['polarity_ratio'], ascending=[False])
        .head(topN)
    )

    pr_by_articles['article_url'] = (
    'https://www.sports.ru/'
    + pr_by_articles['channel_name'].astype(str) + '/blogs/'
    + pr_by_articles['article_id'].astype(str) + '.html'
    )

    pr_by_articles.drop('article_id', axis=1, inplace=True)

    # а теперь айдишники превращаем в имена авторов
    pr_by_articles['authors_name'] = pr_by_articles['authors_id'].apply(lambda x: ', '.join([get_author_name(id) for id in x]))

    # какие столбцы нам нужны для показа polarity статей, и в оптимальном порядке. например, урлы не на другом экране
    cols_for_pr = ['polarity_ratio','title','channel_name','article_url','authors_name','dislikes_ratio','votes_total']
    pr_by_articles = pr_by_articles[cols_for_pr]
    # без ratio всё-таки точнее... надо было сразу так назвать колонку, сейчас лень переделывать повсюду :)
    pr_by_articles.rename(columns={'polarity_ratio':'polarity'}, inplace=True)
    # pr_by_articles = pr_by_articles[['polarity', 'title', 'authors_name']]
    table_path = None
    if saving:
        undertext='''Показатели:<br>
<b>polarity</b> - метрика, отражающая неопределённость пользователей в оценке статьи (чем больше, тем уже разрыв между лайками и дизлайками) <br>
<b>dislikes_ratio</b> - доля дизлайков конкретной статьи<br>
<br>Выборка:<br>Учитываются статьи, получившие больше медианного значения голосов, но не менее 20-и.
        '''
        table_path = saving_results(
            table=pr_by_articles, date_from=date_from, date_to=date_to,
            output_folder=output_folder,
            caption_table=f'Статьи: топ-{topN} по полярности за {date_from} - {date_to}',
            table_fname_prefix=fname_prefix, tb_colors=TB_COLORS['shady'],
            undertext=undertext,
            url_cols='article_url'
        )
    else:
        display(pr_by_articles)

    return table_path

# %% [code] {"id":"g0f74yZZKlkP","execution":{"iopub.status.busy":"2026-12-13T08:16:09.345008Z","iopub.execute_input":"2026-12-13T08:16:09.345784Z","iopub.status.idle":"2026-12-13T08:16:09.386746Z","shell.execute_reply.started":"2026-12-13T08:16:09.345754Z","shell.execute_reply":"2026-12-13T08:16:09.385649Z"},"jupyter":{"outputs_hidden":false}}
# ----- медианная полярность статей в разрезе каналов -----

def stat_art_polarity_by_channels(df, topN=7, date_from=None, date_to=None,
                          min_votes_threshold=MIN_VOTES_THRESHOLD,
                        min_art_threshold=MIN_ART_THRESHOLD,
                          saving=False, output_folder=None,
                          fname_prefix='art_polarity_by_channels'):

    '''
    Считаем и показываем\сохраняем медианную полярность статей в разрезе каналов
    '''
    # учитываются каналы с кол-вом статей >= MIN_ART_THRESHOLD и числом голосов > MIN_VOTES_THRESHOLD

    pr_by_channels = (
        df.query('votes_total >= @min_votes_threshold')
            .groupby(['channel_name'], as_index=False)
            .agg(
                polarity=('polarity_ratio', 'mean'), #7.12 передумал, среднее теперь :) арг., что наобоорт, медиана здесь малопоказательна как раз по причине отсутствия выбросов # тут решил именно медиану, ибо высокие PR оч. редки
                votes_mean=('votes_total', 'mean'),
                dislikes_ratio_mean=('dislikes_ratio', 'mean'), # и ещё среднюю долю дизов добавим ради интереса
                articles_count=('article_id', 'count')
            )
            .assign(dislikes_ratio_pct=lambda d: (d['dislikes_ratio_mean'] * 100).round(1)) # долю дизов выведем как процент
            .drop(columns=['dislikes_ratio_mean'])
            .sort_values(by=['polarity', 'votes_mean'], ascending=[False, False])
            .query('articles_count >= @min_art_threshold')
            .reset_index(drop=True)
            .head(topN)
        )
    # просто для лучшести и красоты переставили :)
    pr_by_channels = pr_by_channels[['channel_name','polarity','votes_mean','dislikes_ratio_pct','articles_count']]
    chart_path = None
    undertext='''Показатели:<br>
<b>polarity</b> - метрика, отражающая неопределённость пользователей в оценке статьи (чем больше, тем уже разрыв между лайками и дизлайками)<br>
<b>articles_count</b> - количество статей <i>из выборки</i> в канале<br>
<b>dislikes_ratio_pct</b> - средний процент дизлайков в таковых статьях.<br>
<br>Выборка:<br>Учитываются статьи, получившие больше медианного значения голосов (но не менее 20-и), в каналах, содержащих не менее 3 статей.
        '''
    if saving:
        chart_path = saving_results(
            table=pr_by_channels, date_from=date_from, date_to=date_to,
            output_folder=output_folder,
            caption_table=f'Средняя полярность статей в разрезе каналов за {date_from} - {date_to}',
            undertext=undertext,
            table_fname_prefix=fname_prefix, tb_colors=TB_COLORS['shady']
        )
    else:
        display(pr_by_channels)

    return chart_path

# %% [markdown] {"id":"7ur1U37YI9NS","jupyter":{"outputs_hidden":false}}
# #### Тэги. Основные статы

# %% [code] {"id":"ftBchT2lOEjM","execution":{"iopub.status.busy":"2026-12-13T08:16:09.388346Z","iopub.execute_input":"2026-12-13T08:16:09.389544Z","iopub.status.idle":"2026-12-13T08:16:09.423348Z","shell.execute_reply.started":"2026-12-13T08:16:09.389512Z","shell.execute_reply":"2026-12-13T08:16:09.421963Z"},"jupyter":{"outputs_hidden":false}}
# ----- тут АГРЕГИРУЕМ основные статы по тэгам -----

def agg_main_tags_stats(df):
    '''
    Отдельная функция для такой агрегации нужна только потому,
    что так удобнее потом делать стату по каналам в отдельности :)
    '''
    tags_stats = (
        df
        # .drop_duplicates('authors_id') # ЕРУНДУ СПОРОЛ. Так от всех статей автора остаётся лишь одна...
        .groupby(['single_tag', 'tag_name'], as_index=False)
        .agg(
            art_count = ('article_id', 'count'),
            words_mean = ('words_count', 'mean'),
            imgs_mean = ('images_count', 'mean'),
            votes_mean = ('votes_total', 'mean'),
            likes_mean = ('votes_likes', 'mean'), #нужны, чтобы найти самый likeable тэг
            dislikes_ratio_mean = ('dislikes_ratio', 'mean'),
            polarity_mean = ('polarity_ratio', 'mean'),
            )
    .assign(dislikes_pct=lambda d: (d['dislikes_ratio_mean'] * 100).round(1)) # долю дизов выведем как процент
    .drop('dislikes_ratio_mean', axis=1)
    .sort_values(by=['art_count', 'votes_mean'], ascending=[False, False])
    )

    #если надо проверить стату конкретного тэга :)
    # display(tags_stats.query('tag_name.str.contains("Александр Мостовой", na=False)'))

    # вот этой хитрой конструкцией находим число уникальных авторов для каждого тэга
    # взрываем тэги по авторам, потом мёржим по тэгам, выбиваем дубли из пар тэг-автор,
    # дальше просто групбай по тэгам и счёт...
    aut_tag_merge = (df
                    .explode('authors_id')
                    .merge(tags_stats, on='single_tag', how='inner'))
    # разбил "агрегат" на 2 части для удобочитаемости
    unique_aut = (aut_tag_merge[['single_tag', 'authors_id']]
                .drop_duplicates()
                .groupby('single_tag', as_index=False).count()
                .rename(columns={'authors_id':'authors_num'})
                )

    tags_stats = tags_stats.merge(unique_aut, on='single_tag', how='left')
    # делаем урлы из тэгов
    tags_stats['tag_url'] = 'https://www.sports.ru'+ tags_stats['single_tag'].astype(str)
    # простейший способ изменить порядок столбцов
    col_for_tags = ['tag_name','art_count','votes_mean', 'likes_mean', 'dislikes_pct','polarity_mean', 'words_mean', 'imgs_mean', 'authors_num','tag_url']
    # для красоты округляем параметры типа среднего кол-ва слов до целых
    tags_stats[['votes_mean','likes_mean','words_mean','imgs_mean']] = tags_stats[['votes_mean','likes_mean','words_mean','imgs_mean']].round(0).astype('Int64')
    # красота! теперь можно сохранить или просто показывать...

    # возвращаем дфрейм, где тэги отсортированы по популярности (кол-ву статей с ними)
    return tags_stats[col_for_tags]
    # для статьи, делаем разные сортировки
    # return tags_stats[col_for_tags].sort_values(by='imgs_mean', ascending=False)


# ----- основные (и очевидные) группировки по тэгам c сохранением и показом... -----

def stat_tags_main(df, topN=20, date_from=None, date_to=None,
                   min_votes_threshold=MIN_VOTES_THRESHOLD,
                   min_art_threshold=MIN_ART_THRESHOLD,
                   saving=False, by_channels=False, output_folder=None,
                   fname_prefix='tags_main_statistics'):

    '''
    На входе: "взорванный" по тэгам дфрейм.
    Параметры: уже многажды описанные.
    На выходе: таблица\файл с основными статами по каждому тэгу в пределах топN.
    '''
    # главную агрегацию вынес отдельно
    # tags_main_stats = agg_main_tags_stats(df).query('art_count >= @min_art_threshold')[:topN]
    # 25.11 УБРАЛ фильтр по колву статей. Выглядит странно, когда в сводке 15 тэгов в футболе, и ОДИН в хоккее, а больше ничего... При этом общий фильтр выполняется, в хоккее и
    tags_main_stats = agg_main_tags_stats(df)[:topN]
    # для отдельных под-сводок (напр., топ по среднему кол-ву изображений для тэга) включил фильтр, и ещё добавил условие по авторам
    # tags_main_stats = agg_main_tags_stats(df).query('art_count > 2 and authors_num > 1')[:topN]

    # если реквестовали разбивку по каналам,
    if by_channels:
        # плюс собирания каналов через вэлью_каунтс - они уже отсортированы по ДЕСКу!
        channels_list = df['channel_name'].value_counts().index
        paths = []
        # бесконечный итератор по ключам до начала цикла (подсмотрел у ИИшки, чтобы не мусорить лишними счётчиками и проверками)
        colors_cycle = cycle(TB_COLORS)
# tb_colors=TB_COLORS[next(colors_cycle)]   #каждый канал - в своём цвете (пока не начнут повторяться:), удобно ориентироваться
        # берём порцию данных поканально и отправляем в Агрегатор
        for channel in channels_list:
            tags_stats_by_channel = (
                agg_main_tags_stats(
                    df.query('channel_name == @channel'))
                # ).query('art_count >= @min_art_threshold')[:topN]  # а надо ли нам НА ЭТОМ этапе выкидывать тэги, если они меньше чем в 3 статьях? мне думается, что таки нет...
                )[:topN]
            if len(tags_stats_by_channel) >= min_art_threshold and not saving:
                print(f'{'-'*20} Информация по тэгам на канале {channel} {'-'*20}')
                display(tags_stats_by_channel)
                print('-'*80, '\n')
            elif not saving:
                print(f'Для канала {channel} недостаточно данных, кол-во тэгов меньше {min_art_threshold}')
                print('-'*80)

            # если по каналу не нашлось тэгов, удовл. входному фильтру, записывать файл не надо
            if saving and len(tags_stats_by_channel) > 0:
                by_channels_path = Path(output_folder) / 'by_channels/'
                tb_path = saving_results(
                    table=tags_stats_by_channel, date_from=date_from, date_to=date_to,
                    output_folder=by_channels_path,
                    table_fname_prefix = f'{channel}_tags_stat',
                    caption_table=f'Основные статы по тэгам на канале {channel}',
                    bar_width=120, # по дефолту широковатые колонки выходят
                    url_cols=['tag_url'], tb_colors=TB_COLORS[next(colors_cycle)]   #каждый канал - в своём цвете (пока не начнут повторяться:), удобно ориентироваться
                )
                # собираем пути, чтобы потом склеить в общий хтмл
                paths.append(by_channels_path / tb_path[1])

    table_path = None
    merged_path = None
    # текст-расшифровка показателей под таблицей
    undertext='''Показатели:<br>
<b>art_count</b> - количество статей с данным тэгом <i>из выборки</i><br>
<b>likes_mean</b> - среднее количество лайков для статей с данным тэгом<br>
<b>dislikes_pct</b> - процент дизлайков для статей с данным тэгом.<br>
<br>Выборка:<br>статьи, получившие за указанный период столько же (или больше) голосов, сколько получили 95% статей, но не меньше 3.
    '''
# <br>(плюс) .query('art_count > 2 and authors_num > 1')    
    if saving:
        table_path = saving_results(
            table=tags_main_stats, date_from=date_from, date_to=date_to,
            output_folder=output_folder,
            caption_table=f'Основные статистики по тэгам (топ-{topN}, общ. частотность) за период {date_from} - {date_to}',
            url_cols=['tag_url'], undertext=undertext,
            table_fname_prefix=fname_prefix, tb_colors=TB_COLORS['pastel']
        )
        # если нужно было считать стату по каналам
        if by_channels:
            # общий файл со статам в разрезе каналов
            merged_path = adu.merge_html_files(paths,
                            output_path=Path(output_folder) / f'by_channels/tags_stat_by_channels.html',
                            main_caption=f'Основные статистики по тэгам (топ-{topN}) в разрезе каналов за период {date_from}-{date_to}'
                            )
            print('Общий файл с инфой по тэгам в разрезе каналов сохранён здесь:', merged_path)
            # костыль для вывода линка в хтмл
            if merged_path:
                merged_path = 'by_channels/tags_stat_by_channels.html'
    else:
        if not(by_channels):
            print('Информация по тэгам в целом')
            display(tags_main_stats)

    # возвр. второй элемент tuple (там путь, если сохранялась табличка) и путь до "сборного" файла по каналам
    #   если хотели только посмотреть, будет (None, None) на выходе
    return (table_path[1] if table_path else None, merged_path)

# %% [markdown] {"id":"GGomW_UAAOKV","jupyter":{"outputs_hidden":false}}
# #### Частотность тэгов

# %% [code] {"id":"DRLHRW3SwYo-","execution":{"iopub.status.busy":"2026-12-13T08:16:09.426255Z","iopub.execute_input":"2026-12-13T08:16:09.426603Z","iopub.status.idle":"2026-12-13T08:16:09.476418Z","shell.execute_reply.started":"2026-12-13T08:16:09.426578Z","shell.execute_reply":"2026-12-13T08:16:09.475220Z"},"jupyter":{"outputs_hidden":false}}
# --- калькулируем частотность тэгов из датафрейма несколькими способами ---

def calc_tag_frequency(df, method='rel_channel'):
    '''
    Несколькими способами калькулируем частотность тэгов из датафрейма.

    На входе: датафрейм, в котором след. колонки по порядку:
    0 - имя тэга, строка
    1 - имя канала
    2 - число статей с этим тэгом
    3 - число статей в канале

    Методы:
    abs_channel, rel_channel, abs_total, simple_mean, harm_mean

    На выходе: для rel_channel-дфрейм с тэгами и частотностью (после merge порядок нарушается)
        , для остальных - просто частотность (по исходному порядку тэгов).

    '''

    df=df.copy()

    df.rename(
        columns={df.columns[0]:'tag_name',
                 df.columns[1]:'channel_name',
                 df.columns[2]:'arts_num',
                 df.columns[3]:'arts_in_channel'}, inplace=True
        )

    tag_frequency = pd.Series()
    # абсолютная частотность внутри каналов (кол-во упоминаний тэга к колву статей в канале)
    tag_frequency = df['arts_num'] / df['arts_in_channel']

    if method == 'abs_channel':
        return tag_frequency

    # относительная частотность внутри каналов (процент от максимальной частоты тэга в канале)
    if method == 'rel_channel':
        df['tag_frequency'] = tag_frequency
        # макс. частота тэга в конкретном канале
        max_freq_by_channel = (df.groupby(['channel_name'], as_index=False).agg(
            freq_max = ('tag_frequency', 'max'))
        )
        # мёржим, чтобы иметь эту частоту в дфрейме
        df = df.merge(max_freq_by_channel, on='channel_name', how='left')
        df['relative_tag_frequency'] = 100*df['tag_frequency'] / df['freq_max']

        # возвращаем как дфрейм с дв. индексом (тег, канал) (так удобно дальше маппить)
        return df.set_index(['tag_name', 'channel_name'])['relative_tag_frequency']

    # ОБЩАЯ частотность - доля тэга в числе статей по ВСЕМ каналам
    tag_frequency_total = pd.Series()
    tag_frequency_total = df['arts_num'] / df['arts_in_channel'].unique().sum()

    # метод абс. частотность - колво тэга к числу _всех_ статей
    if method == 'abs_total':
        return tag_frequency_total

    # метод простое среднее между част. по каналам и общей частотностью
    if method == 'simple_mean':
        return 0.5*(tag_frequency+tag_frequency_total)

    # метод ГАРМОНИЧЕСКОЕ среднее
    if method == 'harm_mean':
       tag_frequency= tag_frequency * tag_frequency_total / (tag_frequency + tag_frequency_total)
       return tag_frequency

# %% [code] {"id":"TkIZ20-XSwLV","execution":{"iopub.status.busy":"2026-12-13T08:16:09.478401Z","iopub.execute_input":"2026-12-13T08:16:09.479161Z","iopub.status.idle":"2026-12-13T08:16:09.533461Z","shell.execute_reply.started":"2026-12-13T08:16:09.479113Z","shell.execute_reply":"2026-12-13T08:16:09.532030Z"},"jupyter":{"outputs_hidden":false}}
def stat_tags_frequency(
        df, top_tags_by_freq_num=15, date_from=None, date_to=None,
        saving=False, output_folder=None, fname='tags_frequency', caption=''):
    '''
    Узнаём частотность ДЛЯ ТОП-тэгов и сохраняем
    upd. для обычной статы нам не нужны фильтры, например, по кол-ву авторов, но пусть сразу будут
    upd. тогда же(8.12). хм, у нас таки 55процентиль - 1... то есть если фильтр минимально
     по статьям на тэг > 1, выкидываем 55% дсета сразу... пожалуй, не буду тут такой фильтр включать,
     тут реально не нужен он...
    '''

    agg_tags_numbers = (
        df
        .groupby(['single_tag','tag_name','channel_name'], as_index=False)
        .agg(
            arts_num = ('article_id', 'count'),
            authors_using = ('authors_id', 'nunique'),
            arts_in_channel = ('arts_in_channel', 'first')
        )
        .sort_values(by='arts_num', ascending=False)
        .rename(columns={'article_id':'arts_num'})
    )
    # print(agg_tags_numbers['arts_num'].quantile([.85, .90]))
    art_num_for_top_tags_p90 = agg_tags_numbers['arts_num'].quantile(.80)
    # print(art_num_for_top_tags_p90)
    all_tags_num = len(df['single_tag'].drop_duplicates())
    all_tags_num_ = len(agg_tags_numbers)
    print(f'Всего уникальных тэгов за период {date_from}-{date_to}: {all_tags_num}')
    print(f'Всего уникальных тэгов за период {date_from}-{date_to} (с агрегацией по каналам): {all_tags_num_}')

    # топ-фильтр применим отдельно, когда будем выбирать топ-тэги. а тут нужен минимальный фильтр
    # agg_tags_numbers = filtering_for_top_tags(agg_tags_numbers, min_art_threshold, min_authors_using)
    #  upd неск минут спустя - вообще вынес фильтровальную логику в основной код, пусть будет видно, что конкретно мы выбираем из дфрейма
    #    час спустя - вернул фильтр по колву статей, инчае получается не показательный отчёт...
    agg_tags_numbers = agg_tags_numbers.query('arts_num > @art_num_for_top_tags_p90')
    print(f'Количество тэгов после фильтра по кол-ву статей под топ-тэги: {len(agg_tags_numbers)}')

    #  относительная частотность тэгов
    rel_freq = calc_tag_frequency(agg_tags_numbers[['single_tag','channel_name','arts_num','arts_in_channel']])
    agg_tags_numbers['relative_tag_freq_pct'] = agg_tags_numbers.set_index(
    ["single_tag", "channel_name"]
).index.map(rel_freq)

    # другая частотность - среднее между общей и поканальной
    mean_freq = calc_tag_frequency(agg_tags_numbers[['single_tag','channel_name','arts_num','arts_in_channel']], method='simple_mean')
    agg_tags_numbers['mean_tag_freq'] = mean_freq

    # ОБЩАЯ частотность - доля тэга в числе статей по ВСЕМ каналам
    #   ...убрал её

    # ну и гармоническое средее зафигачим ) пока не решил, юзать ли или нет, или юзать, но взять просто среднее...
    mean_freq = calc_tag_frequency(agg_tags_numbers[['single_tag','channel_name','arts_num','arts_in_channel']], method='harm_mean')
    agg_tags_numbers['harm_mean_tag_freq'] = mean_freq

    agg_tags_numbers.sort_values(by=['relative_tag_freq_pct','arts_num'], ascending=[False, False], inplace=True)

    res_path = None
    undertext='''Показатели:<br>
<b>relative_tag_freq_pct</b> - частота тэга, выраженная в процентах от максимально частотного тэга в соотв. канале.<br>
<br>Выборка:<br>Статьи из каналов, в которых за указанный период кол-во публикаций больше 3,
<br>получившие столько же (или больше) голосов, сколько получили 95% статей, но не меньше 3;<br>
тэг упоминается в количестве этих статей, которое больше 80 процентиля.
    '''

    if saving:
            # добавляем колонку с урлом
        agg_tags_numbers['tag_url'] = 'https://www.sports.ru/' + agg_tags_numbers['single_tag']
        cols_to_show = ['tag_name', 'channel_name', 'arts_num', 'authors_using', 'relative_tag_freq_pct', 'tag_url']
        res_path = save_table_with_bars(
            agg_tags_numbers[cols_to_show][:top_tags_by_freq_num],
            path = output_folder / fname,
            caption=f'Топ-{top_tags_by_freq_num} тэгов по каналам за {date_from}-{date_to}',
            undertext=undertext,
            exclude_cols=[], url_cols=['tag_url'], decimals=1, tb_colors=TB_COLORS['greeny'])
    else:
        display(agg_tags_numbers[:top_tags_by_freq_num])

    # дфрейм пригодится, возвращаем
    return res_path, agg_tags_numbers

# %% [code] {"id":"9BltboXeM8ag","execution":{"iopub.status.busy":"2026-12-13T08:16:09.535323Z","iopub.execute_input":"2026-12-13T08:16:09.535735Z","iopub.status.idle":"2026-12-13T08:16:09.577904Z","shell.execute_reply.started":"2026-12-13T08:16:09.535698Z","shell.execute_reply":"2026-12-13T08:16:09.576727Z"},"jupyter":{"outputs_hidden":false}}
# ----- "Топ тэггеров" с байесовским сглаживанием -----

def stat_tags_taggers_rating(
        df, topN=10, date_from=None, date_to=None,
        saving=False, output_folder=None, fname='top_taggers', caption=''):
    '''
    Вычисляем топ любителей ставить тэги. Это не абсолютный топ, а рейтинг,
    сглаженный через байесовское усреднение.
    '''

    tags_art_author_stats = (
        df
        .groupby('authors_id', as_index=False)
        .agg(
            tags_used=('single_tag', 'count'),
            num_articles=('article_id', 'nunique'),
            unique_tags_per_aut=('single_tag', 'nunique')
            # убираем авторов с малым числом статей
            #  upd. решил не применять фильтр для MiTCh, но применять для вывода "любителей тэгов"
            #  объяснение - ну, странно сразу отсекать на такую метрику людей с 1 статьёй. Но в дальнейшем уже можно делать выбор среди тех, у которых 2-3 статьи
            # .query('num_articles >= @MIN_ART_THRESHOLD')
            # ещё апдейт - решил оставить 1 статью, применять байес. сглаживание при выводе топа "тэггеров"
        )
    )

    print('...размер датафрейма после фильтрации и "взрыва"', tags_art_author_stats.shape)

    tags_art_author_stats['authors_id'] = tags_art_author_stats['authors_id'].astype(int)
    # имена вместо айди
    tags_art_author_stats['authors_name'] = tags_art_author_stats['authors_id'].map(get_author_name)


    # tags ratio
    tags_art_author_stats['tags_per_article'] = (
        tags_art_author_stats['tags_used'] / tags_art_author_stats['num_articles']
    ).round(2)

    # ВАЖНЫЙ показатель! по нему будем фильтровать Митча (а ещё считаем коэф в рейтинге)
    author_tags_per_art = tags_art_author_stats['tags_per_article'].median()
    print('Медиана тэгов, проставляемых рандомным автором в статье:', author_tags_per_art)

# --- Рейтинг на основе байесовского среднего ---
    # константу выберем как медианное кол-во статей авторов + 1 (ставил раньше просто 2)
    c_bayes= 1 + tags_art_author_stats['num_articles'].median()

    tags_art_author_stats['tags_ratio_bayes'] =(
        (tags_art_author_stats['tags_used'] + c_bayes*author_tags_per_art)
        / (tags_art_author_stats['num_articles'] + c_bayes)
    ).round(2)
# ---------

    res_path = None
    undertext='''Показатели:<br>
<b>tags_used</b> - общее кол-во тэгов, используемых автором<br>
<b>unique_tags_per_aut</b> - кол-во уникальных тэгов, используемых автором<br>
<b>tags_per_article</b> - фактическая доля тэгов на статью<br>
<b>tags_ratio_bayes</b> - доля тэгов на статью; сглаженный через байесовское среднее рейтинг.<br>
<br>Выборка:<br>Статьи, получившие столько же (или больше) голосов, сколько получили 95% статей, но не меньше 3.<br>
    '''
    if saving:
        # сохраняем топ тэггеров
        tags_art_author_stats['author_url'] = 'https://www.sports.ru/profile/' + tags_art_author_stats['authors_id'].apply(lambda x: str(x))
        cols_to_show = ['authors_name', 'tags_used', 'num_articles', 'unique_tags_per_aut',
            'tags_per_article', 'tags_ratio_bayes', 'author_url']
        # для статьи
        # cols_to_show = ['authors_name', 'tags_used', 'num_articles','tags_per_article', 'tags_ratio_bayes']

        res_path = save_table_with_bars(
            tags_art_author_stats[cols_to_show].sort_values(by='tags_ratio_bayes', ascending=False)[:topN],
            path=output_folder / fname,
            caption=caption,
            undertext=undertext,
            exclude_cols=[], url_cols=['author_url'], decimals=1, bar_width=130, tb_colors=TB_COLORS['olive'])
    else:
        print('\nКороли тэгирования :)')
        display(tags_art_author_stats.sort_values(by='tags_ratio_bayes', ascending=False).reset_index(drop=True)[:topN])

    return res_path, tags_art_author_stats

# %% [markdown] {"id":"xBUJr4IY7644","jupyter":{"outputs_hidden":false}}
# #### Тэги: Likeability

# %% [code] {"id":"S444XSWvRRxM","execution":{"iopub.status.busy":"2026-12-13T08:16:09.579901Z","iopub.execute_input":"2026-12-13T08:16:09.580439Z","iopub.status.idle":"2026-12-13T08:16:09.620856Z","shell.execute_reply.started":"2026-12-13T08:16:09.580410Z","shell.execute_reply":"2026-12-13T08:16:09.619377Z"},"jupyter":{"outputs_hidden":false}}
def stat_tags_likeability(df, topN=7, date_from=None, date_to=None,
                          min_votes_threshold=MIN_VOTES_THRESHOLD,
                          saving=False, output_folder=None, caption_table='',
                          fname_prefix='tags_likeability', tb_colors=TB_COLORS['bluey']):
    '''
    показываем статы по лайкам\дизам для конкретных тэгов,
    получается прокси-метрика "нравистости" тэгов (голоса-то эти, конечно, для _статей_,
    и захватывают все упомян. тэги, даже непричастные :)
    '''

    table_path = None
    # текст-расшифровка показателей под таблицей
    undertext='''Показатели:<br>
<b>dislikes_pct</b> - средний процент дизлайков для статей с данным тэгом<br>
<b>art_count</b> - количество статей с данным тэгом из выборки<br>
<b>likes_mean</b> - среднее <i>абсолютное</i> количество лайков<br>
<b>authors_num</b> - количество авторов, использовавших данный тэг в статьях из выборки.<br>
<br>Выборка:<br>статьи, получившие за указанный период столько же (или больше) голосов, сколько получили 95% статей, но не меньше 3.
<br>Считаются тэги, которые упоминаются как минимум в 4 таких статьях.
    '''
    if saving:
        table_path = saving_results(
            table=df, date_from=date_from, date_to=date_to,
            output_folder=output_folder,
            caption_table=caption_table,
            undertext=undertext, bar_width=150,
            table_fname_prefix=fname_prefix, tb_colors=tb_colors
        )
    else:
        display(df)

    return table_path

# %% [markdown] {"id":"xvh1zOOt1-8y","jupyter":{"outputs_hidden":false}}
# #### Трендовость (trendiness)

# %% [code] {"id":"uyLuwICtLRof","execution":{"iopub.status.busy":"2026-12-13T08:16:09.622451Z","iopub.execute_input":"2026-12-13T08:16:09.622789Z","iopub.status.idle":"2026-12-13T08:16:09.657846Z","shell.execute_reply.started":"2026-12-13T08:16:09.622762Z","shell.execute_reply":"2026-12-13T08:16:09.656762Z"},"jupyter":{"outputs_hidden":false}}
# ----- второе "ноухау" :) - метрика trendiness!  -----

def stat_authors_trendiness(df, top_tags_df):
    '''
    Рассчитываем "трендовость" авторов - это нам нужно, чтобы получить трендисов и митчей,
        посередине этот рейтинг непоказательный.
    !Ничего не записываем и не показываем.
    На входе - дфрейм со взорванными тэгами и авторами,
        и N уже вычисленных топ-тэгов (c частотностью! надо, чтобы считать разный вес по тэгам - в след. версии)
    На выходе - дфрейм с рейтингом trendiness
    '''

    # нужен агрегат со всеми тэгами, которые авторы употребляли, чтобы чекнуть, топ они или не топ
    #  плюс усложним = добавим и кол-во статей для кажд. автора из нашей выборки...
    aut_tags_numarts = (
        df
        .groupby(['authors_id','single_tag','article_id'], as_index=False)  #если не вкл. article_id, то будем считать УНИКАЛЬНЫЕ тэги от автора, то есть если он поставил 1,2,3 в одной статье и 1,2,3 в другой - будет 3, а не 6!
        .agg(
            num_articles=('article_id', 'count'),
            channel=('channel_name', 'first'),   # 10.12 прокинем и канал. сейчас мне видится, что показательнее всего эта метрика будет работать при разделении авторов по каналам...
            # unique_tags_per_aut=('single_tag', 'nunique')
        )
        .merge(
            df.groupby('authors_id').agg(articles_count=('article_id', 'nunique')), on='authors_id', how='left'
        )
        .sort_values(by='num_articles', ascending=False)
        )

    # в красноречивый столбец заносим, есть ли тэг автора в списке топ-N тэгов за период
    aut_tags_numarts['is_top_tag'] = aut_tags_numarts['single_tag'].isin(top_tags_df['single_tag'])

    # таким хитрым образом добавляем тэг, если он == ТОП тэгу
    #   это нужно лишь для того, чтобы посчитать уникальные ТОП-тэги по кажд. автору (у нас есть юники-тэги, и чтобы дальше их использовать, нужны такие же топы)
    # aut_tags_numarts['top_tag_id'] = aut_tags_numarts['single_tag']*aut_tags_numarts['is_top_tag']

    aut_tags_numarts['top_tag_id'] = np.where(aut_tags_numarts['is_top_tag'], aut_tags_numarts['single_tag'], np.nan)
    # агрегируем
    trendiness = (
        aut_tags_numarts.groupby('authors_id', as_index=False)
                .agg(
                    total_tops=('is_top_tag', 'sum'),
                    articles_count=('articles_count', 'first'),
                    num_tags=('single_tag', 'count'),
                    unique_tops=('top_tag_id', 'nunique'),
                    unique_num_tags=('single_tag', 'nunique'),
                    trendiness_all_tags=('is_top_tag', 'mean'),
                    channel=('channel', 'first'),   # 10.12 прокинем и канал
                )
    )

    trendiness['trendiness_unique_tags_pct'] = 100*trendiness['unique_tops'] / trendiness['unique_num_tags']
    trendiness['author_name'] = trendiness['authors_id'].map(get_author_name)
    trendiness['author_url'] = 'https://www.sports.ru/profile/' + trendiness['authors_id'].apply(lambda x: str(x))

    return trendiness

# %% [markdown] {"id":"_5iCVzcKxrwf","jupyter":{"outputs_hidden":false}}
# #### Каналы

# %% [code] {"id":"TM1tQtw8URbv","execution":{"iopub.status.busy":"2026-12-13T08:16:09.661205Z","iopub.execute_input":"2026-12-13T08:16:09.661503Z","iopub.status.idle":"2026-12-13T08:16:09.704887Z","shell.execute_reply.started":"2026-12-13T08:16:09.661478Z","shell.execute_reply":"2026-12-13T08:16:09.703466Z"},"jupyter":{"outputs_hidden":false}}
def main_channels_stats(df, topN=10, date_from=None, date_to=None,
                        saving=False, by_channels=False, output_folder=None,
                        caption='',
                        table_fname_prefix='chan_main_stats',
                        exclude_cols=[], url_cols=[], bar_width=110,
                        tb_colors=TB_COLORS['bluey']):
    '''
    Основные статы по каналам
    '''

    # группировка по каналам для тэгов, находим кол-во тэгов на статью
    tags_by_channels_df =(
        df
        # .dropna(subset='single_tag')  # тут мы дропаем статьи без тэгов - но тогда не сойдётся по статьям с агрег. ниже
        .groupby('channel_name', as_index=False)
        .agg(
            articles=('article_id', 'nunique'),
            tags=('single_tag', 'nunique'),
        )
        .assign(tags_mean = lambda x: np.round(x['tags'] / x['articles'], 1))
    )

    # основные статы по каналам, теперь можно и тэги добавить!
    channels_add_stats = (
        df
        .drop_duplicates('article_id')    #в тэговом фрейме айди статьи ост. уникальным, нет такого, чтобы один id был в разных каналах. Мы теряем вторых и третьих и т.д. авторов, но здесь они нам не понадобятся
        .groupby('channel_name', as_index=False)
        .agg(
            articles=('article_id', 'nunique'),
            blogs=('blog_id', 'nunique'),
            words_md=('words_count', 'median'),
            images_md=('images_count', 'median'),
            votes_md=('votes_total', 'median'),
            dislikes_ratio_pct=('dislikes_ratio', 'mean'), #13.12 заменил мед. на сред., потому что получаме несколько каналов с НУЛЁМ дизрэйшо по медиане, не особо информативно...
            # dislikes_mean=('dislikes_ratio', 'mean')
        )
        .assign(dislikes_ratio_pct = lambda x: np.round(x['dislikes_ratio_pct']*100, 1)) # в процентах симпатичнее
        .merge(tags_by_channels_df, on=['channel_name','articles'], how='left')
        .sort_values(by='articles', ascending=False)
    ).head(topN)

# # ----------- это в бэклог ----------------
    # # способ нормально отображать перевёрнутую табличку, но наша функция сохранения такой вид не понимает...
    # inv_table = channels_add_stats.T
    # inv_table['ind'] = inv_table.index
    # inv_table.index = range(0, len(inv_table))
    # inv_table.columns = inv_table.loc[0, :]
    # inv_table.drop(0, axis=0, inplace=True)
    # cols = inv_table.columns.tolist()
    # cols = [cols[-1]] + cols[:-1]   # последний элемент в начало, остальные следом
    # inv_table = inv_table.reindex(columns=cols)
    # inv_table.rename(columns={'channel_name':''}, inplace=True) # стираем назв. угловой колонки

    # display(inv_table)
# # ---------------------------------------------

    # текст-расшифровка показателей под таблицей
    undertext='''Показатели:<br>
    <b>words_md</b> - количество слов на статью, медиана<br>
    <b>images_md</b> - количество изображений на статью, медиана<br>
    <b>votes_md</b> - количество голосов на статью, медиана<br>
    <b>dislikes_ratio_pct</b> - процент дизлайков на статью, среднее<br>
    <b>tags_num</b> - количество уникальных тэгов в канале<br>
    <b>tags_mean</b> - тэгов в среднем на статью<br>
    '''
    res_path = None

    if saving:
        res_path = saving_results(
                table=channels_add_stats,
                date_from=date_from, date_to=date_to,
                output_folder=output_folder,
                table_fname_prefix=table_fname_prefix,
                caption_table=caption,
                exclude_cols=exclude_cols, url_cols=url_cols, bar_width=bar_width,
                tb_colors=tb_colors, undertext=undertext
                )
    else:
        display(channels_add_stats)

    return res_path