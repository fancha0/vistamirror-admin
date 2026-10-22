import unittest
from unittest.mock import Mock
import dev_server
from backend_modules.notification_poster import default_poster_bytes
from backend_modules.notification_platform import NotificationDispatchService

class NotificationPosterFallbackTests(unittest.TestCase):
    def test_brand_asset_is_bundled_and_is_a_png(self):
        self.assertTrue(default_poster_bytes().startswith(b'\x89PNG\r\n\x1a\n'))

    def test_missing_or_unreadable_candidates_use_local_default(self):
        for candidates in ([], [{'itemId':'series','tag':'v1','source':'series_primary'}]):
            handler=dev_server.AppHandler.__new__(dev_server.AppHandler)
            handler._log_event=Mock()
            handler._build_emby_primary_image_url_for_config=lambda **kw:'http://nas/image'
            handler._fetch_emby_primary_image_for_config=Mock(side_effect=RuntimeError('missing'))
            result=handler._resolve_playback_notification_image_assets(emby_config={},item_id='episode',event_key='playback.pause',image_candidates=candidates)
            self.assertEqual(result['selectedCandidate']['source'],'default_poster')
            self.assertEqual(result['photoPayload']['photoBytes'],default_poster_bytes())
            self.assertEqual(result['posterUrl'],'')

    def test_rejected_remote_photo_uses_default_upload_and_keeps_buttons(self):
        sender=Mock();sender.send_photo.side_effect=RuntimeError('Bad Request: failed to get HTTP URL content')
        markup={'inline_keyboard':[[{'text':'Emby','url':'https://example.test/'}]]}
        result=NotificationDispatchService(telegram_sender=sender)._dispatch_telegram(config={'botToken':'fixture','chatId':'1'},text='播放通知',context={'photoUrl':'http://nas/image','defaultPhotoBytes':b'default','replyMarkup':markup})
        self.assertEqual(result['mode'],'photo_default')
        self.assertEqual(sender.send_photo_file.call_args.kwargs['photo_bytes'],b'default')
        self.assertEqual(sender.send_photo_file.call_args.kwargs['reply_markup'],markup)
        sender.send_text.assert_not_called()

    def test_default_upload_failure_still_delivers_text(self):
        sender=Mock();sender.send_photo_file.side_effect=RuntimeError('invalid photo')
        result=NotificationDispatchService(telegram_sender=sender)._dispatch_telegram(config={'botToken':'fixture','chatId':'1'},text='完整通知',context={'defaultPhotoBytes':b'default'})
        self.assertEqual(result['mode'],'text');sender.send_text.assert_called_once()

    def test_long_playback_caption_keeps_photo_and_full_text(self):
        sender=Mock();text='长'*1100
        result=NotificationDispatchService(telegram_sender=sender)._dispatch_telegram(config={'botToken':'fixture','chatId':'1'},text=text,context={'photoBytes':b'poster','preservePhoto':True})
        self.assertEqual(result['mode'],'photo_file')
        self.assertEqual(sender.send_photo_file.call_args.kwargs['caption'],'')
        self.assertEqual(sender.send_text.call_args.kwargs['text'],text)

    def test_failure_after_photo_delivery_does_not_send_another_photo(self):
        sender=Mock();sender.send_text.side_effect=RuntimeError('timeout')
        with self.assertRaises(RuntimeError):
            NotificationDispatchService(telegram_sender=sender)._dispatch_telegram(config={'botToken':'fixture','chatId':'1'},text='长'*1100,context={'photoBytes':b'poster','photoUrl':'https://example.test/image','defaultPhotoBytes':b'default','preservePhoto':True})
        sender.send_photo_file.assert_called_once();sender.send_photo.assert_not_called()
