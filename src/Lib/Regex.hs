module Lib.Regex (Regex, matches) where

import qualified Text.Regex.TDFA as RT
import qualified Text.Regex.Base as RB
import qualified Options.Applicative  as Opt
import           Options.Generic      (ParseField, readField)
import           Data.Text (Text)

newtype Regex = Regex RT.Regex

instance ParseField Regex where
    readField = Opt.eitherReader $ \s -> case (RB.makeRegexM s :: Maybe RT.Regex) of
        Just r  -> Right (Regex r)
        Nothing -> Left ("Invalid regex: " ++ s)

matches :: Text -> Regex -> Bool
text `matches` (Regex regex) = RB.matchTest regex text