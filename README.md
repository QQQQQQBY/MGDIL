# MGDIL

# 1 Process Original Dataset

## 1.1 Original Dataset Info

| Dataset                     | year | number   | profile | tweets | retweet | post | quote | Graph | annotation                                   | label reliablity | human  | bot    | Notes                                                                                                                                                                                                 |
|-----------------------------|------|----------|---------|--------|---------|------|-------|-------|----------------------------------------------|------------------|--------|--------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Botometer-Feedback-2019     | 2019 | 529      | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | manually labeled                             | High             | 386    | 143    | 
| botwiki-2019                | 2019 | 704      | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | self-identified bot accounts                 | High             | 0      | 704    | 
| celebrity-2019              | 2019 | 5,970     | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | CNets Team                                   | High             | 5,970   | 0      | 
| cresci-rtbust-2019          | 2019 | 759      | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | manually labeled                             | High             | 368    | 391    | 
| cresci-stock-2018           | 2017 | 25,987    | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | behavior pattern detection+manual verfication | High             | 7,479  | 18,508  | 
| gilani-2017                 | 2017 | 2,652     | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | manually labeled                             | High             | 1,522   | 1,130   | 
| political-bots-2019         | 2019 | 62       | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | @josh emerson provided                       | High             | 0      | 62     | 
| vender-purchased-2019       | 2019 | 1,088     | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | fake followers                               | High             | 0      | 1,088   |
| verified-2019               | 2019 | 2,000     | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | Verified human accounts                      | High             | 2000   | 0      | 
| midterm-2018                | 2018 | 50,538    | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | Manual annotation + External validation      | High             | 8,092   | 42,446  | 
| pronbots-2019               | 2019 | 21,964   | ✅       | ❌      | ❌       | ❌    | ❌     | ❌     | Automatically identified through its sharing behavior |                  | 0      | 21,964 | 
| Cresci-2015                 | 2015 | 5,301    | ✅       | ✅      | ✅       | ✅    | ❌     | ✅     | purchased                                    |                  | 1,950   | 3,351   | 
| Cresci-2017                 | 2017 | 12,843    | ✅       | ✅      | ✅       | ✅    | ❌     | ❌     | Manual annotation + External validation      |                  | 3,474   | 9,369   | 
| Twibot-20                   | 2020 | 10,826   | ✅       | ✅      | ✅       | ✅    | ❌     | ✅     | Manual annotation                            |                  | 5,237  | 6,589  | 
| Fox8-2023                   | 2023 | 2,280     | ✅       | ✅      | ✅       | ✅    | ❌     | ❌     | spontaneously exposed                        |                  | 1,140  | 1,140  | 


## 1.2 Remove Repeated User IDs and Divide Domain IDs

Remove duplicate ids from older years and keep duplicates if they appear in the latest year, and divide the domain ids based on the years.

**Table.** Source and filtered statistics of the datasets used in our experiments. The 13 older datasets are used for training, while Twibot-2020 and Fox-2023 are used as the validation and test datasets. Abbreviations: Cresci-stock-18 = C-S-18, Botometer-Feedback-2019 = B-F-19, Cresci-RTbust-2019 = C-R-19, Political-bots-2019 = P-B-19, Vendor-purchased-2019 = V-P-19.

| Statistics | Cresci-2015 | Cresci-2017 | Gilani-17 | C-S-18 | Midterm-18 | B-F-19 | Botwiki-19 | Celebrity-19 | C-R-19 | P-B-19 | Pornbots-19 | V-P-19 | Verified-19 | Total | Twibot-2020 | Fox-23 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Source Human | 1,950 | 3,474 | 1,522 | 7,479 | 8,092 | 386 | 0 | 5,970 | 368 | 0 | 0 | 0 | 2,000 | 31,241 | 5,237 | 1,140 |
| Source Bot | 3,351 | 9,369 | 1,130 | 18,508 | 42,446 | 143 | 704 | 0 | 391 | 62 | 21,964 | 1,088 | 0 | 99,156 | 6,589 | 1,140 |
| **Source Total** | 5,301 | 12,843 | 2,652 | 25,987 | 50,538 | 529 | 704 | 5,970 | 759 | 62 | 21,964 | 1,088 | 2,000 | 130,397 | 11,826 | 2,280 |
| Filtered Human | 1,950 | 3,471 | 1,249 | 6,171 | 8,056 | 380 | 0 | 5,901 | 340 | 0 | 0 | 0 | 1,960 | 29,478 | 4,754 | 285 |
| Filtered Bot | 3,351 | 5,910 | 307 | 2,027 | 12,115 | 39 | 198 | 0 | 101 | 18 | 5,104 | 310 | 0 | 29,480 | 6,569 | 1,140 |
| **Filtered Total** | 5,301 | 9,381 | 1,556 | 8,198 | 20,171 | 419 | 198 | 5,901 | 441 | 18 | 5,104 | 310 | 1,960 | 58,958 | 11,323 | 1,425 |
| **Domain ID** | 0 | 0 | 0 | 1 | 1 | 2 | 2 | 2 | 2 | 2 | 2 | 2 | 2 | - | - | - |

## 1.3 Metadata and Post Summaration Features

**Table. Definition of profile-related features used in our study.**

| Category | Profile Feature | Derived/Original | Explanation |
|---|---|---|---|
| Profile Basic Information | followers_count | Original | The number of followers following the account. |
| Profile Basic Information | friends_count | Original | The number of other accounts followed by the account. |
| Profile Basic Information | ff_ratio | Derived | The ratio between the number of followers and followings. |
| Profile Basic Information | statuses_count | Original | The total number of tweets posted by the account. |
| Profile Basic Information | favourites_count | Original | The total number of posts liked by the account. |
| Profile Basic Information | listed_count | Original | The number of times the account has been added to public lists by other users. |
| Profile Basic Information | verified | Original | Indicates whether the account is officially verified by the platform. |
| Profile Basic Information | protected | Original | Indicates whether the account’s posts are protected and visible only to approved followers. |
| Profile Basic Information | default_profile | Original | Indicates whether the account is still using the platform’s default profile settings or theme. |
| Profile Basic Information | default_profile_image | Original | Indicates whether the account is still using the platform’s default profile image. |
| Profile Basic Information | geo_enabled | Original | Indicates whether geographic location features are enabled for the account. |
| Profile Basic Information | lang_hint | Derived | The language type of the user's description. |
| Profile Text Statistics Features | desc_length | Derived | The length of the profile description text. |
| Profile Text Statistics Features | emoji_count | Derived | The number of emoji characters appearing in the profile description. |
| Profile Text Statistics Features | has_url_in_desc | Derived | Indicates whether the profile description contains a URL. |
| Profile Text Statistics Features | has_mention_in_desc | Derived | Indicates whether the profile description contains an @mention. |
| Profile Text Statistics Features | has_hashtag_in_desc | Derived | Indicates whether the profile description contains a hashtag. |
| Profile Text Statistics Features | has_email_in_desc | Derived | Indicates whether the profile description contains an email address. |
| Profile Text Statistics Features | has_phone_in_desc | Derived | Indicates whether the profile description contains a phone number. |
| Profile Text Statistics Features | has_promo_keyword_in_desc | Derived | Indicates whether the profile description contains promotional or marketing-related keywords. |
| Profile Text Statistics Features | url_category_desc | Derived | The category or type assigned to the URL found in the profile description. |
| Profile Text Statistics Features | has_url_in_bio | Derived | Indicates whether the profile includes an external URL in the bio section. |
| Profile Text Statistics Features | url_category_bio | Derived | The category or type assigned to the URL provided in the profile bio. |
| Name Features | name_length | Derived | The character length of the account’s display name. |
| Name Features | name_digit_ratio | Derived | The proportion of numeric characters in the display name. |
| Name Features | name_special_char_ratio | Derived | The proportion of special characters in the display name. |
| Name Features | screen_name_length | Derived | The character length of the account’s screen name. |
| Name Features | screen_name_digit_ratio | Derived | The proportion of numeric characters in the screen name. |
| Name Features | screen_name_underscore_ratio | Derived | The proportion of underscore characters in the screen name. |
| Name Features | name_screen_name_similarity | Derived | The similarity score between the display name and the username. |
| Profile Completeness Features | location_present | Derived | Indicates whether the account has filled in the location field in its profile. |
| Profile Completeness Features | profile_banner_url_present | Derived | Indicates whether the account has set a profile banner image. |
| Profile Completeness Features | profile_use_background_image | Original | Indicates whether the account uses a background image as part of its profile appearance. |
| Profile Completeness Features | time_zone_present | Derived | Indicates whether a time zone field is available in the account profile. |
| Profile Completeness Features | profile_background_tile | Original | Indicates whether the profile background image is configured to repeat in a tiled manner. |
| Profile Completeness Features | utc_offset_present | Derived | Indicates whether a UTC offset field is available in the account profile. |
| Language and Geographic Features | lang_timezone_mismatch | Derived | Indicates whether the account’s language-related signals are inconsistent with its time zone information. |
| Language and Geographic Features | location_generic_flag | Derived | Indicates whether the profile location is generic, vague, or not a specific geographic place. |
| Text | Description Text | Original | The account’s profile description. |

**Table. Definition of tweet-event-related features used in our study.**

| Category | Tweet Event Feature | Explanation |
|---|---|---|
| Topic Summary | content_topic | The main topics covered in the user’s tweets, such as Politics, Business, Entertainment, Lifestyle, Technology, Cryptocurrency, Sports, and Culture. |
| Topic Summary | sentiment_polarity | The overall sentiment polarity of the user’s tweets, categorized as Positive, Neutral, or Negative. |
| Topic Summary | emotion_tone | The dominant emotional tone expressed in the tweets, such as CalmOrObjective, EmotionalNonHostile, HostileOrAggressive, or MixedOrUnclear. |
| Topic Summary | linguistic_style | The writing style of the tweets, such as Casual, Formal, MechanicalOrTemplateLike, or Aggressive. |
| Topic Summary | communicative_function | The primary communicative purpose of the tweets, such as InformationSharing, SelfPromotion, OpinionsOrComplaints, RandomStatementsOrThoughts, MeNow, QuestionsToFollowers, PresenceMaintenance, or Anecdote. |


## 1.4 Instruction-Tuning Dataset

You can get the  Instruction-Tuning Dataset from [Google Drive](https://drive.google.com/drive/folders/1Vu4S0bTI0U3cMvucyxVlGhPSnVrIdbuM?usp=share_link) .
