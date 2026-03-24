
## Quick schema of `/test.npy` and `train.npy`

- Shape: `[num_samples, num_features + 1]`
- Data type: `float32`
- Column order:
  - first: processed numeric features
    - verified,protected,default_profile_image,location_present,profile_banner_url_present,profile_use_background_image,profile_background_tile,time_zone_present,utc_offset_present,ff_ratio,desc_length,emoji_count,has_url_in_desc,has_mention_in_desc,has_hashtag_in_desc,has_email_in_desc,has_phone_in_desc,has_promo_keyword_in_desc,has_url_in_bio,name_length,name_digit_ratio,name_special_char_ratio,screen_name_length,screen_name_digit_ratio,screen_name_underscore_ratio,name_screen_name_similarity,lang_timezone_mismatch,location_generic_flag,followers_count_log1p,friends_count_log1p,statuses_count_log1p,favourites_count_log1p,listed_count_log1p, label
  - last: label

## Quick schema of `test_with_source.npy`

- Shape: `[num_samples, num_features + 2]`
- Data type: `float32`
- Column order:
  - first: processed numeric features
    - verified,protected,default_profile_image,location_present,profile_banner_url_present,profile_use_background_image,profile_background_tile,time_zone_present,utc_offset_present,ff_ratio,desc_length,emoji_count,has_url_in_desc,has_mention_in_desc,has_hashtag_in_desc,has_email_in_desc,has_phone_in_desc,has_promo_keyword_in_desc,has_url_in_bio,name_length,name_digit_ratio,name_special_char_ratio,screen_name_length,screen_name_digit_ratio,screen_name_underscore_ratio,name_screen_name_similarity,lang_timezone_mismatch,location_generic_flag,followers_count_log1p,friends_count_log1p,statuses_count_log1p,favourites_count_log1p,listed_count_log1p, label
  - last: source, Twibot-20: 0, Fox8-2023: 1

## Explicit transformed feature names

- `followers_count` -> `followers_count_log1p`
- `friends_count` -> `friends_count_log1p`
- `statuses_count` -> `statuses_count_log1p`
- `favourites_count` -> `favourites_count_log1p`
- `listed_count` -> `listed_count_log1p`
- Convert all boolean columns to integers (`True -> 1`, `False -> 0`)
- Drop columns if present: `description`, `created_at`, `default_profile`, `geo_enabled` (Twibot-20 do not provide these fileds).