import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT_DIR = str(Path(__file__).resolve().parents[1])
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import pandas as pd
import plotly.express as px
import streamlit as st
from src.analytics.pipeline import run_analytics

st.set_page_config(page_title='Bluesky Pulse', page_icon='🦋', layout='wide')
BLUE = '#1185FE'
COLORS = {'Likes': '#1185FE', 'Reposts': '#16A085', 'Replies': '#F59E0B', 'Other': '#94A3B8'}
st.title('🦋 Bluesky Pulse')
st.caption('Social media intelligence • Bluesky Jetstream × Google BigQuery')

with st.sidebar:
    st.header('Dashboard settings')
    window = st.selectbox('Analysis window (minutes)', [2, 5, 15, 30, 60], index=1)
    lookback = st.selectbox('Minimum retrieval window (minutes)', [15, 30, 60, 120, 1440, 4320, 10080], index=5)
    language = st.selectbox('Analysis language', ['en', 'de', 'fr', 'es'])
    historical = st.checkbox('Exclude historical posts', True)
    activity = st.checkbox('Exclude high-activity accounts', True)
    threshold = st.number_input('Account activity threshold', min_value=1, value=100)
    debug = st.checkbox('Show schemas and debugging', False)
    refresh = st.button('Refresh data', type='primary')

@st.cache_data(ttl=60, show_spinner=False)
def load_analytics(window, lookback, language, historical, activity, threshold):
    end = datetime.now(timezone.utc)
    start = end - timedelta(minutes=max(lookback, 2 * window))
    results = run_analytics(source='bigquery', start_time=start, end_time=end,
                            window_minutes=window, exclude_historical=historical,
                            exclude_high_activity=activity, activity_threshold=threshold,
                            language=language)
    return results, start, end

if refresh:
    load_analytics.clear()
try:
    started = time.perf_counter()
    with st.spinner('Retrieving data and running analytics…'):
        results, start, end = load_analytics(window, lookback, language, historical, activity, threshold)
    st.sidebar.caption(f'Loaded in {time.perf_counter() - started:.1f} seconds')
except Exception as exc:
    st.error('Analytics pipeline failed.')
    st.exception(exc)
    st.stop()

def frame(key):
    value = results.get(key)
    return value.copy() if isinstance(value, pd.DataFrame) else pd.DataFrame()

def col(df, *names):
    lookup = {str(c).lower(): c for c in df.columns}
    return next((lookup[n.lower()] for n in names if n.lower() in lookup), None)

def table(df, limit=20):
    if df.empty:
        st.info('No results in this window.')
    else:
        st.dataframe(df.head(limit), hide_index=True, use_container_width=True)

def missing(df, description):
    st.info(f'{description} unavailable for this window or schema.')
    if not df.empty:
        st.caption('Available columns: ' + ', '.join(map(str, df.columns)))
        table(df, 10)

def plot(fig, height=350):
    fig.update_layout(height=height, margin=dict(l=12, r=16, t=18, b=15),
                      legend_title_text='', hoverlabel=dict(namelength=-1))
    st.plotly_chart(fig, use_container_width=True)

def ranking_data(df, labels, values, n=10):
    label, value = col(df, *labels), col(df, *values)
    if df.empty or label is None or value is None:
        return pd.DataFrame(), label, value
    d = pd.DataFrame({'label': df[label].astype(str), 'value': pd.to_numeric(df[value], errors='coerce')})
    return d.dropna().sort_values('value', ascending=False).head(n), label, value

def rank_chart(df, labels, values, axis, n=10):
    d, _, value = ranking_data(df, labels, values, n)
    if d.empty:
        missing(df, axis)
        return
    fig = px.bar(d.sort_values('value'), x='value', y='label', orientation='h',
                 text_auto='.3~g', color_discrete_sequence=[BLUE], labels={'value': axis, 'label': ''})
    fig.update_traces(cliponaxis=False)
    plot(fig, max(300, len(d) * 32 + 65))

def times(df):
    c = col(df, 'event_time')
    return pd.to_datetime(df[c], utc=True, errors='coerce') if c is not None else pd.Series(pd.NaT, index=df.index, dtype='datetime64[ns, UTC]')

posts, engagement, filtered = frame('posts'), frame('engagement'), frame('filtered_posts')
flagged, hashtags, keywords = frame('flagged_accounts'), frame('hashtags'), frame('keywords')
entities, trends, ranked = frame('entities'), frame('trends'), frame('ranked_posts')
reference = pd.to_datetime(results.get('reference_time'), utc=True, errors='coerce')
if posts.empty or pd.isna(reference):
    st.warning('No usable posts. Increase the retrieval window or check ingestion.')
    st.stop()

cutoff = reference - pd.Timedelta(minutes=window)
def current(df):
    t = times(df)
    return df.loc[(t > cutoff) & (t <= reference)].copy()

p, e = current(posts), current(engagement)
lag = (pd.Timestamp.now(tz='UTC') - reference).total_seconds() / 60
st.caption(f'Analysis: {cutoff:%Y-%m-%d %H:%M:%S} – {reference:%H:%M:%S} UTC • Latest pipeline reference {lag:.1f} min ago')
if lag > 5:
    st.warning('Historical snapshot: the latest analysed post is more than 5 minutes old.')
else:
    st.caption('Recent data • manual refresh (60-second cache)')

kind = col(e, 'event_type', 'engagement_type', 'type', 'collection', 'action')
def classify(value):
    token = str(value).strip().lower().split('.')[-1]
    return {'like': 'Likes', 'likes': 'Likes', 'repost': 'Reposts', 'reposts': 'Reposts',
            'reply': 'Replies', 'replies': 'Replies'}.get(token, 'Other')
if kind is not None:
    e['_kind'] = e[kind].map(classify)
    counts = e['_kind'].value_counts()
else:
    counts = pd.Series(dtype=int)

c = st.columns(4)
c[0].metric('Posts captured', f'{len(p):,}' if col(posts, 'event_time') is not None else '—')
for card, name in zip(c[1:], ['Likes', 'Reposts', 'Replies']):
    card.metric(name, f'{counts.get(name, 0):,}' if kind is not None and (e.empty or (e['_kind'] != 'Other').any()) else '—')

ENTITY = ('entity', 'name', 'term')
SCORE = ('trend_score', 'final_score', 'score', 'ranking_score')
HASHTAG = ('hashtag', 'tag', 'term')
COUNT = ('count', 'frequency', 'mentions', 'post_count', 'mention_count')
KEYWORD = ('keyword', 'term', 'word')
KEYSCORE = ('tfidf_score', 'tfidf', 'tf_idf', 'score', 'weight', 'count')
entity_top, _, _ = ranking_data(trends, ENTITY, SCORE, 1)
hash_top, _, _ = ranking_data(hashtags, HASHTAG, COUNT, 1)
a, b, c = st.columns(3)
a.metric('Top trending entity', entity_top.iloc[0]['label'] if not entity_top.empty else '—')
b.metric('Top hashtag', hash_top.iloc[0]['label'] if not hash_top.empty else '—')
author = col(p, 'did', 'author_did', 'author')
c.metric('Active posting accounts', f'{p[author].nunique():,}' if author is not None else '—')
st.divider()

main, topics_tab, momentum, top_posts, quality = st.tabs(['Overview', 'Topics & entities', 'Trend momentum', 'Top posts', 'Data quality'])
with main:
    left, right = st.columns([3, 2])
    with left:
        st.subheader('Trending entities')
        rank_chart(trends, ENTITY, SCORE, 'Trend score')
    with right:
        st.subheader('Engagement distribution')
        if counts.empty:
            missing(e, 'Engagement types')
        else:
            d = counts.rename_axis('type').reset_index(name='events')
            fig = px.pie(d, names='type', values='events', hole=.58, color='type', color_discrete_map=COLORS)
            fig.update_traces(textinfo='percent+label')
            plot(fig, 385)
    st.subheader('Likes vs. reposts vs. replies over time')
    if kind is not None and not e.empty:
        interval = '1min' if window <= 15 else '5min'
        d = pd.DataFrame({'time': times(e).dt.floor(interval), 'type': e['_kind']})
        d = d.dropna().groupby(['time', 'type']).size().reset_index(name='events')
        grid = pd.date_range(cutoff.floor(interval), reference.floor(interval), freq=interval)
        d = d.set_index(['time', 'type']).reindex(pd.MultiIndex.from_product([grid, sorted(e['_kind'].unique())], names=['time','type']), fill_value=0).reset_index()
        fig = px.line(d, x='time', y='events', color='type', markers=True, color_discrete_map=COLORS, labels={'time':'Time (UTC)', 'events':'Captured events'})
        plot(fig)
    else:
        missing(e, 'Engagement time series')
    st.caption('Overview metrics count captured events, not lifetime Bluesky totals. Topic rankings use the existing pipeline filters.')

with topics_tab:
    left, right = st.columns(2)
    with left:
        st.subheader('Trending hashtags')
        rank_chart(hashtags, HASHTAG, COUNT, 'Post frequency', 15)
    with right:
        st.subheader('Trending keywords')
        rank_chart(keywords, KEYWORD, KEYSCORE, 'Keyword score', 15)
    st.subheader('Named entity mentions')
    rank_chart(entities, ENTITY, COUNT, 'Mentions in retrieved context', 15)
    st.caption('Named entities may include people, organisations, places and other concepts.')

with momentum:
    st.subheader('Current vs. previous analysis window')
    name = col(trends, *ENTITY)
    prev = col(trends, 'previous_count', 'prev_count', 'previous', 'previous_mentions', 'prev_mentions')
    curr = col(trends, 'current_count', 'curr_count', 'current', 'current_mentions', 'curr_mentions')
    if name is not None and prev is not None and curr is not None and not trends.empty:
        d = trends[[name, prev, curr]].copy()
        d.columns = ['Entity', 'Previous window', 'Current window']
        for k in ['Previous window', 'Current window']:
            d[k] = pd.to_numeric(d[k], errors='coerce')
        d = d.dropna().nlargest(12, 'Current window').melt(id_vars='Entity', var_name='Window', value_name='Mentions')
        plot(px.bar(d, x='Entity', y='Mentions', color='Window', barmode='group', color_discrete_sequence=['#94A3B8', BLUE]), 390)
    else:
        missing(trends, 'Window comparison')
    st.subheader('Trend growth')
    rank_chart(trends, ENTITY, ('growth_rate', 'growth', 'growth_pct', 'growth_percent', 'growth_ratio'), 'Pipeline growth value')
    with st.expander('Trend details'):
        table(trends)

with top_posts:
    st.subheader('Highest engagement posts')
    score = col(ranked, 'engagement_score', 'score', 'total_engagement')
    label = col(ranked, 'text', 'post_text', 'post_uri', 'uri')
    if score is not None and label is not None and not ranked.empty:
        d = ranked.copy()
        d['_score'] = pd.to_numeric(d[score], errors='coerce')
        d = d.dropna(subset=['_score']).sort_values('_score', ascending=False)
        top = d.head(10).copy()
        top['_label'] = [f'{i+1}. {str(v)[:85]}' for i, v in enumerate(top[label])]
        if not top.empty:
            plot(px.bar(top.iloc[::-1], x='_score', y='_label', orientation='h', labels={'_score':'Engagement score','_label':''}, color_discrete_sequence=[BLUE]), 420)
        table(d.drop(columns='_score'))
    else:
        missing(ranked, 'Post engagement ranking')
    st.caption('Rankings depend on engagement events that can be matched to retrieved posts.')

with quality:
    st.subheader('Engagement matching coverage')
    coverage = results.get('coverage', {})
    st.write(coverage)
    st.subheader('Retrieved data')
    a, b, c = st.columns(3)
    a.metric('Loaded posts', f'{len(posts):,}')
    b.metric('Loaded engagement events', f'{len(engagement):,}')
    c.metric('Flagged accounts', f'{len(flagged):,}')
    st.subheader('High-activity accounts')
    table(flagged)
    if kind is not None and counts.get('Other', 0):
        st.warning('Some engagement types were not recognised; they are displayed as Other.')
        st.write(e.loc[e['_kind'] == 'Other', kind].value_counts())
    if debug:
        st.write('Query start:', start, 'Query end:', end)
        for key in ['posts', 'engagement', 'hashtags', 'keywords', 'entities', 'trends', 'ranked_posts']:
            st.write(key, frame(key).columns.tolist())
